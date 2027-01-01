"""Offline receipt-pinned CI waits: no publication or real network adapter."""
import dataclasses
import errno
import json
import time
import uuid
import weakref
from collections import Counter
from pathlib import Path
from unittest.mock import Mock, patch

from support import (ci_binding, fill_history, Fixture, ScriptDriver, without_blocked_age,
                     forget_ledger, forget_work_view, with_vcs_wait_driver)
from mizu import acceptance, delivery_settlement
from mizu_development import vcs
from mizu_development import wait_delivery
from mizu_development import author_notices
from mizu_development import ci_requests, ci_waits, work_wait_results
from mizu_development.driver_config import EvidenceBounds
from mizu.kernel import Driver
from mizu.errors import Busy, Denied
from mizu.fs import PREVIEW_BYTES, canonical, digest, read_json
from support import history_write_json as write_json
from mizu.project import Project
from mizu_development.publication import Publication
from mizu_development import open_pages, waits, work_rows
from mizu.distribution import public_source_identity
from mizu.storage import _automatic_snapshot_gc
from mizu.runtime import Context, Engine, _role_events_due, should_run
from mizu_development.vcs_poll import poll_project_vcs
from mizu_development.vcs_poll_state import refresh_poll_state
from mizu_development.open_pages import _writer_wait_liveness
from mizu_development import vcs_responses

SHA = "b" * 40

class CiWaitFixture(Fixture):
    def setUp(self):
        super().setUp()
        self.config = with_vcs_wait_driver(self.config, updates={
            "poll_enabled": True, "command": ["configured-adapter"],
            "poll_max_ci_wait_targets": 2})
        drivers = dict(self.config.drivers)
        drivers["ci_dispatch"] = Driver("ci_dispatch", ("configured-adapter",), 20, 524288,
                                        "ci_dispatch_observations", 0)
        self.config = dataclasses.replace(self.config, drivers=drivers)
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.publication, self.receipt = self.published("a" * 40, code_digest="c" * 64, files={})
        self.wait = {"kind": "ci", "publication_id": self.publication.id, "checks": ["unit", "lint"]}
        self.clock = 1000
        self.state = {}

    def published(self, source="d" * 40, *, code_digest=None, branch="published", sha=SHA, files=None):
        publication = Publication(
            self.project.root, source,
            self.snapshot["code_digest"] if code_digest is None else code_digest,
            branch, "push",
            projection=public_source_identity(self.snapshot["files"] if files is None else files))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        return publication, publication.complete(intent, sha)

    def receipt_for(self, *, code_digest=None, branch="published", source="d" * 40, sha=SHA):
        return self.published(source, code_digest=code_digest, branch=branch, sha=sha)[1]

    def descendant(self, label, *, parent=None, publish=True, verified=False):
        snapshots = self.project.snapshots
        (self.project.workspace / 'descendant.txt').write_text(label)
        captured = snapshots.capture_files(self.project.workspace)
        verification = ({'passed': True, 'code_digest': captured['code_digest'], 'run': 'offline'}
                        if verified else None)
        snap = snapshots.create(captured, goal='Goal', state='State', run='offline',
                                outcome='wait', summary=label, verification=verification,
                                **({'parent': parent} if parent else {}))
        if publish:
            snapshots.publish(snap)
        return snap

    def block(self, key="item", actor="worker", wait=None):
        seed = self.store.create(actor=actor, idempotency_key=key, title="Observe CI")["record"]["work_item"]
        return self.store.transition(seed["id"], expected_rev=1, status="blocked", actor=actor,
                                     wait=self.wait if wait is None else wait)

    def rows(self, state="success", sha=SHA):
        return [{"check": c, "sha": sha, "state": state, "run": "run-" + c} for c in ["lint", "unit"]]

    def poll(self, rows=None, reader=None):
        self.clock += 30
        if reader is None:
            reader = Mock(return_value={"checks": self.rows() if rows is None else rows})
        result = ci_waits.poll(self.config, self.project, self.state, now=self.clock, interval=15, reader=reader)
        return result, reader

    def terminal_payload(self, item, store=None):
        envelope, _ = ci_waits.terminal_evidence(self.store if store is None else store, item)
        return envelope["payload"]

    def assert_no_terminal_evidence(self, item, store=None):
        self.assertIsNone(ci_waits.terminal_evidence(self.store if store is None else store, item))

    def snapshot_history_ids(self, snapshots=None):
        snapshots = self.project.snapshots if snapshots is None else snapshots
        rows = snapshots.history(snapshots.get()["id"], limit=snapshots.history_index)
        return [row["id"] for row in rows]

    def collect_snapshots(self):
        gc = _automatic_snapshot_gc(self.project, 2_000_000_000)
        self.assertEqual(gc["status"], "collected", gc)
        return gc

    def reopen(self, *, history_index=None, change_stream=False, state=False):
        if history_index is not None:
            self.config = dataclasses.replace(
                self.config, limits=dataclasses.replace(self.config.limits, history_index=history_index))
        if change_stream:
            self.config = dataclasses.replace(self.config, vcs={**self.config.vcs, "change_stream_enabled": True})
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        if state:
            self.state = {}
        return self.project

    def assert_absent(self, *paths):
        for path in paths:
            self.assertFalse(path.exists())

    def poll_without_observation(self, rows=None):
        result, reader = self.poll(rows=rows)
        self.assertEqual(result["observed"], 0)
        reader.assert_not_called()
        return result

    def poll_failed(self):
        result, reader = self.poll()
        self.assertFalse(result["ok"])
        reader.assert_not_called()
        return result

    def role_context(self, role_name="worker", capabilities=("vcs_read", "work_items_read")):
        role = dataclasses.replace(self.config.roles[role_name], capabilities=capabilities)
        run = self.project.root / "runs" / uuid.uuid4().hex
        run.mkdir(parents=True)
        return Context(self.config, self.project, role, run, self.project.snapshots.get(), self.project.workspace)

    def reader(self, capabilities=("vcs_read", "work_items_read")):
        return self.role_context(capabilities=capabilities)

    def delivery_context(self, role_name="worker", *, limit=10):
        context = self.role_context(role_name)
        context.wait_events, context.wait_manifests["ci"] = ci_waits.delivery(self.store, role_name, limit=limit)
        return context

    def delivery_entry(self, role_name="worker"):
        context = self.delivery_context(role_name)
        entry, = context.wait_manifests["ci"]
        return context, entry

    def block_with_snapshots(self):
        return self.block(), self.project.snapshots

    def acknowledge_delivery(self, context, events=None):
        selected = context.wait_events if events is None else events
        work_wait_results.complete(context, "ci", {"outcome": "wait", "summary": "Handled selected CI results",
                                    "ack_events": [event["ack_token"] for event in selected]})

    def assert_ack_denied(self, context, events=None):
        with self.assertRaises(Denied):
            self.acknowledge_delivery(context, events)

    def delivery_paths(self, entry):
        shared = ci_waits.shared_store(self.store)
        return (self.project.root / shared.record_name(entry.record_id),
                self.project.root / shared._receipt_name(entry.role, entry.record_id))

class CiWaitTests(CiWaitFixture):
    def test_shared_completion_preserves_each_revision_and_refusal(self):
        ctx = self.context("worker")
        snapshot = self.descendant("Delivery", verified=True)
        publication, _ = self.published(code_digest=snapshot["code_digest"], files=snapshot["files"])
        self.wait["publication_id"] = publication.id
        targets = []
        for i in range(6):
            seed = self.store.create(actor="worker", take=True, idempotency_key=str(i),
                                     title="Verify result")["record"]["work_item"]
            self.store.transition(seed["id"], expected_rev=1, actor="worker", status="doing",
                                  snapshot_id=snapshot["id"])
            self.store.transition(seed["id"], expected_rev=2, actor="worker", status="blocked", wait=self.wait)
            targets.append({"id": seed["id"], "expected_rev": 3})
        _, reader = self.poll()
        reader.assert_called_once()
        self.assertTrue(ci_waits.pending(self.store, "worker"))
        targets[2]["expected_rev"] = 2
        args = dict(targets[0], status="done", snapshot_id=snapshot["id"], also=targets[1:])
        with self.assertRaisesRegex(Denied, "distinct"):
            ctx.handle("work_items_transition", dict(args, also=targets))
        result = ctx.handle("work_items_transition", args)["results"]
        self.assertEqual([r["id"] for r in result], [t["id"] for t in targets])
        for i, row in enumerate(result):
            view = self.store.explain(row["id"])
            if i == 2:
                self.assertIn("re-read", row["error"])
                self.assertEqual(view["history_total"], 3)
            else:
                self.assertEqual((row["rev"], row["status"]), (4, "done"))
                self.assertEqual(view["history"][-1]["snapshot_id"], snapshot["id"])
        ctx.progress_tool = False
        ctx.handle("work_items_transition", args)
        self.assertFalse(ctx.progress_tool)

    def idle_writer_snapshot(self):
        def timed_wait(ctx, *_):
            ctx.handle("finish", {"outcome": "wait", "summary": "Idle parked wait",
                                  "state": "Now: waiting.\nNext: Await CI",
                                  "wait_seconds": 3600})
        engine = Engine(self.config, driver=ScriptDriver(timed_wait))
        self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
        return self.project.snapshots.get()

    def test_should_run_reuses_negative_probes_but_retries_source_errors(self):
        snapshot = self.idle_writer_snapshot()
        worker = self.config.roles["worker"]
        # A successful negative probe is reused; a failed one is retried by
        # routed-event evaluation instead of being memoized.
        for wait_due, expected_calls, check_job in (
                (Mock(return_value=False), 1, True),
                (Mock(side_effect=[OSError("transient"), False]), 2, False)):
            self.config.roles["worker"] = dataclasses.replace(
                worker, capabilities=(tuple(worker.capabilities) + ("check_job",))
                if check_job else worker.capabilities)
            with self.subTest(expected_calls=expected_calls), \
                    patch("mizu.runtime.check_jobs.wake_ready", return_value=False) as check_ready, \
                    patch("mizu_development.work_wait_results.shared_events", wait_due):
                self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
            self.assertEqual(check_ready.call_count, 1)
            self.assertEqual(wait_due.call_count, expected_calls)

    def test_admission_wait_probe_wakes_holder_without_transition_grant(self):
        from mizu.role_admission import _role_event_kinds_due
        # Reviewer is configured without work_items_transition, but holding
        # is a recorded fact: a due shared wait still wakes it.
        with patch("mizu_development.work_wait_results.shared_events", return_value=[{"id": "due"}]) as probe:
            self.assertIn("wait", _role_event_kinds_due(self.project, "reviewer"))
            probe.assert_called_once()

    def test_poll_advances_after_direct_wait_evidence_error(self):
        self.config = dataclasses.replace(
            self.config, limits=dataclasses.replace(self.config.limits, wait_events_limit=1))
        self.reopen(state=True)
        items = [self.block("first"), self.block("second")]
        failed_id, healthy_id = sorted(item["id"] for item in items)
        result, _ = self.poll()
        self.assertEqual(result["observed"], 2)

        evidence = ci_waits._evidence
        failures_left = 2

        def read_evidence(store, item, *, sync=False, receipt_keys=None):
            nonlocal failures_left
            if item["id"] == failed_id and failures_left:
                failures_left -= 1
                raise Busy("injected transient wait evidence failure")
            return evidence(store, item, sync=sync, receipt_keys=receipt_keys)

        def pending_items():
            return self.project.kernel_queues.pending(
                work_wait_results.QUEUE, "role:worker")["messages"]

        state = {}
        with (patch("mizu_development.vcs_poll.poll_upstream", return_value=None),
              patch("mizu_development.vcs_poll.poll_ci", return_value=None),
              patch("mizu_development.vcs_poll.ci_waits.poll", return_value=None),
              patch("mizu_development.vcs_poll.poll_proposals", return_value=None),
              patch.object(ci_waits, "_evidence", side_effect=read_evidence)):
            for tick in range(6):
                poll_project_vcs(self.config, self.project, state,
                                 now=2000 + tick * 15, interval=15)
                if tick == 1:
                    self.assertEqual([row["body"]["work_item"] for row in pending_items()],
                                     [healthy_id])

        self.assertEqual(sorted(row["body"]["work_item"] for row in pending_items()),
                         sorted((failed_id, healthy_id)))
        self.assertEqual(failures_left, 0)

    def test_wait_arriving_between_probes_is_seen_on_next_evaluation(self):
        self.block()
        snapshot = self.idle_writer_snapshot()
        from mizu import queue_facts
        original_due = queue_facts.due

        def due_then_publish(project, role, **kwargs):
            due = original_due(project, role, **kwargs)
            self.poll()
            work_wait_results.mirror_pending(project)
            return due

        with patch.object(queue_facts, "due", side_effect=due_then_publish):
            self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        self.assertTrue(should_run(self.project, snapshot, role_name="worker"))

    def test_terminal_ci_event_wakes_without_ready_cursor_change(self):
        reviewer = dataclasses.replace(
            self.config.roles['reviewer'],
            capabilities=(*self.config.roles['reviewer'].capabilities, 'work_items_transition'))
        self.config = dataclasses.replace(self.config, roles={**self.config.roles, 'reviewer': reviewer})
        self.reopen()
        waiter = self.block('ci-holder', actor='reviewer')
        Engine(self.config, driver=ScriptDriver()).run(self.project, 'reviewer')
        cursor = read_json(self.project.root / 'observed' / 'reviewer.json')
        from mizu_development.consumers import ReadySet
        consumer = next(value for value in self.config.queue_consumers.values() if isinstance(value, ReadySet))
        self.assertFalse(consumer.changed(self.project, self.config, 'reviewer', reviewer, cursor))
        from mizu.kernel.queues import QueueStore
        from mizu_development.work_history import HISTORY_QUEUE
        queue = QueueStore(self.project.root, self.store.queues)
        history_head = queue._head(HISTORY_QUEUE)

        self.poll()
        self.assertEqual(queue._head(HISTORY_QUEUE), history_head)
        self.assertFalse(consumer.changed(self.project, self.config, 'reviewer', reviewer, cursor))
        self.assertTrue(should_run(self.project, self.project.snapshots.get(),
                                   role_name='reviewer', config=self.config))
        self.assertEqual(self.store.get(waiter['id'])['status'], 'blocked')

    def test_cancelled_notice_wakes_once_without_settling_receipt(self):
        snapshot = self.idle_writer_snapshot()
        item = self.block()
        row = {**self.rows("cancelled")[0], "completed_at": "2026-07-20T05:03:20+00:00"}
        worker = self.config.roles["worker"]
        self.config.roles["worker"] = dataclasses.replace(
            worker, event_wakes=tuple(kind for kind in worker.event_wakes if kind != "wait"))
        self.poll([row])
        self.assertFalse(ci_waits.pending(self.store, "worker"))
        self.config.roles["worker"] = worker
        wrong = {**row, "sha": "d" * 40}
        for rows in ([row, wrong], [row, row], [wrong]):
            self.poll(rows)
            self.assertFalse(ci_waits.pending(self.store, "worker"))
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        generation = work_wait_results.input_generation(self.project)
        result, reader = self.poll([row])
        reader.assert_called_once()
        self.assertEqual(result["observed"], 0)
        # A partial cancellation is not terminal evidence. The worker has no
        # shared delivery, so only a real queue message may wake the writer.
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        self.assertNotEqual(work_wait_results.input_generation(self.project), generation)
        notice, = work_wait_results.mirror_pending(self.project)
        detail = json.loads(notice["body"]["detail"])
        self.assertEqual((detail["kind"], detail["checks"]), ("ci_cancelled", [row]))
        self.assertNotIn("conclusion", detail)
        self.assertTrue(should_run(self.project, snapshot, role_name="worker"))

        def consume(ctx, *_):
            message, = ctx.handle("queue_read", {"queue": work_wait_results.QUEUE})["messages"]
            self.assertEqual(message["id"], notice["id"])
            ctx.handle("finish", {"outcome": "wait", "summary": "Notice received",
                                  "state": "Now: partial cancellation.\nNext: Await CI",
                                  "wait_seconds": 3600, "ack_events": [message["ack_token"]]})

        run = Engine(self.config, driver=ScriptDriver(consume)).run(self.project, "worker", event_trigger=True)
        self.assertEqual(run["status"], "completed")
        self.poll([row])
        self.assertEqual(work_wait_results.mirror_pending(self.project), [])
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name="worker"))
        self.assertEqual(self.store.get(item["id"]), item)
        self.assertIsNone(ci_waits.terminal_evidence(self.store, item))
        self.poll()
        success, = work_wait_results.mirror_pending(self.project)
        self.assertNotEqual(success["id"], notice["id"])
        self.assertEqual(json.loads(success["body"]["detail"])["conclusion"], "success")
        self.store.transition(item["id"], expected_rev=2, status="open", actor="worker", reason="Replacement passed")
        with self.assertRaises(Denied):
            ci_waits.shared_store(self.store).get(f"ci-wait:{item['id']}:2:cancelled")

    def test_complete_cancelled_set_settles_the_wait_as_failure(self):
        item = self.block()
        rows = [{**row, "completed_at": "2026-07-20T05:03:20+00:00"} for row in self.rows("cancelled")]
        result, _ = self.poll(rows)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["observed"], 1)
        self.assertEqual([row["conclusion"] for row in ci_waits.pending(self.store, "worker")], ["failure"])
        payload = self.terminal_payload(item)
        self.assertEqual(payload["conclusion"], "failure")
        self.assertEqual([(row["check"], row["state"]) for row in payload["checks"]],
                         [(name, "cancelled") for name in ("lint", "unit")])
        event, = self.delivery_context().wait_events
        self.assertEqual((event["kind"], event["conclusion"]), ("ci", "failure"))

    def test_ready_refuses_invalid_or_unavailable_terminal_source(self):
        from mizu.fs import write_json as write_evidence
        blocked = self.block()
        self.poll()
        path = ci_waits._path(self.store, blocked)
        original = read_json(path)
        original_signature = open_pages.page_ready(self.store)["signature"]
        for changes in ({"holder": "reviewer"}, {"rev": blocked["rev"] + 1},
                        {"wait_digest": "0" * 64}, {"sha": "e" * 40},
                        {"conclusion": "failure"}, {"checks": self.rows("pending")},
                        {"checks": self.rows() + self.rows()}):
            with self.subTest(changes=changes):
                write_evidence(path, {**original, **changes})
                page = open_pages.page_ready(self.store, role_name="worker")
                self.assertEqual(page["total"], 0)
                self.assertEqual(page["unknown_blocked"], 1)
                self.assertEqual(open_pages.blocked_liveness(self.store)["items"][0]["state"], "unknown")
                self.assertFalse(page["coverage_complete"])
        path.write_text("not JSON")
        self.assertEqual(open_pages.page_ready(self.store)["total"], 0)
        write_evidence(path, original)
        with patch("mizu_development.ci_waits._read", side_effect=OSError("unavailable")):
            self.assertEqual(open_pages.page_ready(self.store)["unknown_blocked"], 1)
        self.assertEqual(open_pages.page_ready(self.store)["total"], 1)
        context = self.delivery_context()
        shared = ci_waits.shared_store(self.store)
        envelope, _ = shared.get(context.wait_manifests["ci"][0].record_id)
        shared_path = self.project.root / shared.record_name(envelope["id"])
        write_evidence(shared_path, {**envelope, "payload": {**envelope["payload"], "wait_digest": "0" * 64}})
        self.assertEqual(open_pages.page_ready(self.store)["unknown_blocked"], 1)
        write_evidence(shared_path, envelope)
        opened = self.store.transition(blocked["id"], expected_rev=blocked["rev"], status="open",
                                       actor="worker", reason="receipt_route_terminal: reassess CI")
        current = self.store.transition(opened["id"], expected_rev=opened["rev"], status="blocked",
                                        actor="worker", wait=self.wait)
        # Old evidence is not reused by a later revision of the same wait.
        self.assertEqual(open_pages.page_ready(self.store)["total"], 0)
        current_path = ci_waits._path(self.store, current)
        write_evidence(current_path, original)
        self.assertEqual(open_pages.page_ready(self.store)["unknown_blocked"], 1)
        current_path.unlink()
        self.poll()
        self.assertEqual(open_pages.page_ready(self.store)["total"], 1)
        self.assertNotEqual(open_pages.page_ready(self.store)["signature"], original_signature)

    def test_ci_wait_page_size_one_is_valid_and_zero_is_refused(self):
        self.block("first")
        self.block("second")
        self.poll(self.rows(state="failure"))

        events, _manifest = ci_waits.delivery(self.store, "worker", limit=1)
        self.assertEqual(len(events), 1)
        self.assertEqual(len(ci_waits.pending(self.store, "worker", limit=1)), 1)
        for read in (lambda: ci_waits.delivery(self.store, "worker", limit=0),
                     lambda: ci_waits.pending(self.store, "worker", limit=0)):
            with self.subTest(read=read), self.assertRaises(Denied):
                read()

    def test_diagnosis_is_exact_current_bounded_and_pure(self):
        name = "Offline checks / platform-compatibility (windows-latest, 3.11, 0)"
        wait = self.block(wait={**self.wait, "checks": [name]})["wait"]
        exact = {"check": name, "sha": SHA, "state": "success", "run": "run-1"}
        cases = [
            ([], "absent", 0, 0),
            ([{**exact, "check": "platform-compatibility (windows-latest, 3.11, 0)"}], "absent", 0, 0),
            ([exact, exact], "duplicate", 2, 0),
            ([exact, {**exact, "sha": "d" * 40}], "duplicate", 2, 1),
            ([{**exact, "state": "queued"}], "nonterminal", 1, 0),
            ([{**exact, "state": "running"}], "nonterminal", 1, 0),
            ([{**exact, "sha": "d" * 40}], "wrong_sha", 1, 1),
            ([{**exact, "state": "cancelled"}], "cancelled", 1, 0),
            ([{**exact, "state": "cancelled", "terminal": False}], "nonterminal", 1, 0),
            ([{**exact, "state": "skipped", "terminal": True}], "terminal", 1, 0),
            ([{**exact, "state": "queued", "terminal": True}], "terminal", 1, 0),
            ([{**exact, "state": "success", "terminal": False}], "nonterminal", 1, 0),
            ([exact], "terminal", 1, 0),
            ([{**exact, "state": "failure"}], "terminal", 1, 0),
        ]
        for rows, observation, count, wrong in cases:
            with self.subTest(observation=observation, rows=rows):
                data = {"checks": rows}
                before = canonical([wait, data])
                self.assertEqual(ci_waits.diagnose(wait, data), [{
                    "check": name, "observation": observation,
                    **({"state": rows[0]["state"]} if count == 1 and not wrong else {}),
                    "exact_name_count": count, "wrong_sha_count": wrong}])
                self.assertEqual(ci_waits.terminal(wait, data) is not None, observation in ("terminal", "cancelled"))
                self.assertEqual(canonical([wait, data]), before)
        # A declared conclusion survives the recorded-evidence round trip:
        # the selected rows are re-validated by terminal() on read-back.
        declared = {**exact, "state": "skipped", "terminal": True}
        selected = ci_waits.terminal(wait, {"checks": [declared]})
        self.assertEqual(selected, [declared])
        self.assertEqual(ci_waits.terminal(wait, {"checks": selected}), selected)
        self.assertEqual(ci_waits._covered_checks(selected), selected)
        mismatch, = ci_waits.diagnose(wait, {"checks": [exact], "branch": "other"})
        self.assertEqual(mismatch["observation"], "branch_mismatch")
        self.assertNotIn("state", mismatch)
        for bad_wait, data in (({**wait, "checks": ["x"] * 65}, {"checks": []}),
                               (wait, {"checks": [{**exact, "check": "unsafe\nname"}]}),
                               (wait, {"checks": [exact] * 1025})):
            with self.assertRaises(Denied):
                ci_waits.diagnose(bad_wait, data)

    def test_publication_status_reuses_response_and_only_explains_current_holder_waits(self):
        name = "Offline checks / unit"
        item = self.block(wait={**self.wait, "checks": [name]})
        foreign = self.block("foreign", actor="editor", wait={**self.wait, "checks": ["private"]})
        inactive = self.block("inactive")
        self.store.transition(inactive["id"], expected_rev=2, status="doing", actor="worker")
        reader = self.reader()
        args = {"op": "status", "publication_id": self.publication.id}
        rows = [{"check": "unit", "sha": SHA, "state": "success"}, {"check": name, "sha": "d" * 40, "state": "success"}]
        for current_rows, expected in ((rows, "wrong_sha"), (rows[:1], "absent"),
                                       ([{**rows[1], "sha": SHA, "state": "cancelled",
                                          "completed_at": "2026-07-20T05:03:20+00:00"}], "cancelled"),
                                       ([{**rows[1], "sha": SHA}], "terminal")):
            with self.subTest(expected=expected):
                with patch.object(vcs, "invoke", return_value={"checks": current_rows}) as adapter:
                    observed = reader.handle("vcs_read", args)
                adapter.assert_called_once()
                self.assertEqual(adapter.call_args.args[1], {"op": "status", "branch": "published", "sha": SHA})
                result = observed["result"]
                self.assertEqual(result["checks"], [row for row in vcs_responses.parse_status_checks(
                    {"checks": current_rows}) if row["sha"] == SHA])
                diagnostics = result["ci_waits"]
                self.assertEqual(diagnostics["items"], [{"work_item": item["id"], "rev": 2,
                    "checks": [{"check": name, "observation": expected,
                                **({"state": current_rows[0]["state"]}
                                   if expected in ("terminal", "cancelled") else {}),
                                "exact_name_count": int(expected != "absent"),
                                "wrong_sha_count": int(expected == "wrong_sha")}]}])
                self.assertEqual(diagnostics["observed_checks"], [
                    {key: row[key] for key in ("check", "sha", "state")} for row in current_rows])
                self.assertNotIn(foreign["id"], canonical(diagnostics).decode())
                self.assertNotIn(inactive["id"], canonical(diagnostics).decode())
                self.assertEqual(read_json(reader.run_dir / observed["evidence"]), observed)
                self.assertEqual(self.store.get(item["id"]), item)
                self.assertFalse(ci_waits._path(self.store, item).exists())
                if expected not in ("terminal", "cancelled"):
                    polled, _ = self.poll(rows=current_rows)
                    self.assertEqual(polled["observed"], 0)
        self.assertFalse((self.project.root / "waits").exists())
        # A later normal poll can still retain exact terminal evidence.
        result, _ = self.poll(rows=[{**rows[1], "sha": SHA}])
        self.assertEqual(result["observed"], 1)
        self.assertEqual(self.store.get(item["id"]), item)

    def test_status_diagnostics_require_both_grants_and_receipt_locator(self):
        self.block()
        rows = self.rows() + self.rows(sha="d" * 40)
        for caps in (("vcs_read",), ("vcs_read", "work_items_read")):
            reader = self.reader(caps)
            with patch.object(vcs, "invoke", return_value={"checks": rows}) as adapter:
                observed = reader.handle("vcs_read", {"op": "status", "branch": "published", "sha": SHA})
            adapter.assert_called_once()
            self.assertEqual(observed["result"], {
                "op": "status", "branch": "published", "trust": "external-untrusted",
                "checks": vcs_responses.parse_status_checks({"checks": self.rows()})})
        reader = self.reader(("vcs_read",))
        with patch.object(vcs, "invoke", return_value={"checks": rows}), \
                patch.object(ci_waits, "status_diagnostics", side_effect=AssertionError("not granted")):
            observed = reader.handle("vcs_read", {"op": "status", "publication_id": self.publication.id})
        self.assertNotIn("ci_waits", observed["result"])
        self.assertEqual(observed["result"]["checks"], vcs_responses.parse_status_checks({"checks": self.rows()}))
        reader = self.reader(("work_items_read",))
        with patch.object(vcs, "invoke") as adapter:
            with self.assertRaisesRegex(Denied, "no capability"):
                reader.handle("vcs_read", {"op": "status", "publication_id": self.publication.id})
            adapter.assert_not_called()

    def test_diagnostic_projection_is_bounded_and_filters_receipt_pins(self):
        wait = self.block()["wait"]
        items = [{"id": "wi_" + f"{index:032x}", "rev": 2, "holder": "worker", "wait": wait}
                 for index in range(ci_waits.MAX_DIAGNOSTIC_ITEMS + 2)]
        other = [{**items[0], "wait": {**wait, key: value}} for key, value in (
            ("publication_id", "f" * 64), ("branch", "other"), ("sha", "d" * 40))]
        rows = [{"check": "界" * 256, "state": "x" * 64, "sha": SHA, "run": "r" * 128}
                for _ in range(ci_waits.MAX_DIAGNOSTIC_ROWS + 1)]
        with patch.object(ci_waits, "_items", return_value=iter(other + list(reversed(items)))):
            result = ci_waits.status_diagnostics(self.store, "worker", self.receipt, {"checks": rows})
        self.assertEqual(len(result["items"]), ci_waits.MAX_DIAGNOSTIC_ITEMS)
        self.assertEqual([item["work_item"] for item in result["items"]],
                         [item["id"] for item in items[:ci_waits.MAX_DIAGNOSTIC_ITEMS]])
        self.assertTrue(result["items_truncated"])
        self.assertEqual(len(result["observed_checks"]), ci_waits.MAX_DIAGNOSTIC_ROWS)
        self.assertTrue(result["observed_checks_truncated"])
        self.assertLess(len(canonical(result)), PREVIEW_BYTES)
        with patch.object(ci_waits, "_items", return_value=iter(other)):
            self.assertIsNone(ci_waits.status_diagnostics(self.store, "worker", self.receipt, {"checks": rows}))

    def test_publication_and_ci_evidence_survive_backup_restore(self):
        from mizu.storage import backup, restore
        item = self.block("backup-roundtrip")
        observed, _ = self.poll()
        context = self.delivery_context()
        events = context.wait_events
        self.assertEqual(observed["observed"], 1)
        self.assertEqual(len(events), 1)
        self.acknowledge_delivery(context)

        # Preserve the point-of-no-return marker even when publication has no
        # receipt: restoring without it would authorize a fresh dispatch.
        uncertain = Publication(self.project.root, "d" * 40, "e" * 64, "published", "push",
                                projection=public_source_identity({}))
        uncertain.prepare("uncertain-approval", "uncertain-run")
        uncertain.mark_dispatch()

        self.project.set_control(paused=True)
        archive = self.root / "backup.tar.gz"
        backup(self.project, archive)
        restore(self.config, "restored", archive)
        restored = Project(self.config, "restored", read_only=True)

        self.assertEqual(Publication.read_receipt(restored.root, self.publication.id), self.receipt)
        restored_item = restored.work_items.get(item["id"])
        self.assertEqual(restored_item["wait"], item["wait"])
        self.assertEqual(self.terminal_payload(restored_item, restored.work_items),
                         {key: value for key, value in events[0].items()
                          if key not in ("record_id", "record_digest", "ack_token")})
        entry = context.wait_manifests["ci"][0]
        self.assertTrue(ci_waits.shared_store(restored.work_items).received(
            "worker", entry.record_id, entry.record_digest))
        self.assertEqual(ci_waits.pending(restored.work_items, "worker"), [])

        restored_uncertain = Publication(restored.root, "d" * 40, "e" * 64, "published", "push",
                                         projection=public_source_identity({}))
        with self.assertRaisesRegex(Denied, "outcome unresolved; already dispatched"):
            restored_uncertain.prepare("uncertain-approval", "retry-run")

    def test_wait_evidence_carries_the_job_time(self):
        item = self.block()
        rows = [{"check": c, "state": "success", "sha": SHA, "run": "run-" + c,
                 "started_at": "2026-07-20T05:00:00+00:00",
                 "completed_at": "2026-07-20T05:03:20+00:00"} for c in ["lint", "unit"]]
        observed, _ = self.poll(rows=rows)
        self.assertEqual(observed["observed"], 1)
        events = ci_waits.pending(self.store, "worker")
        self.assertEqual(len(events), 1)
        checks = {row["check"]: row for row in events[0]["checks"]}
        self.assertEqual(checks["unit"]["job_seconds"], 200)
        self.assertEqual(checks["unit"]["started_at"], "2026-07-20T05:00:00+00:00")
        # The stored evidence revalidates through the same parser.
        self.assertEqual(self.terminal_payload(self.store.get(item["id"])),
                         {key: value for key, value in events[0].items()
                          if key not in ("record_id", "record_digest", "ack_token")})

    def test_registration_refuses_invalid_bounds_uncertain_receipts_and_disabled_polling(self):
        bad = [[], ["unit"] * 2, [""], ["x\x85"], ["x\n"], ["x" * 257], [1], ["x\ud800"],
               [str(i) for i in range(65)], ["x" * 256 for _ in range(64)]]
        for i, checks in enumerate(bad):
            with self.subTest(checks=repr(checks)[:80]), self.assertRaises(Denied):
                self.block(str(i), wait={**self.wait, "checks": checks})
        for extra in ({"branch": "other"}, {"sha": "d" * 40}, {"publication_id": "0" * 64}):
            with self.subTest(extra=extra), self.assertRaises(Denied):
                self.block(str(extra), wait={**self.wait, **extra})
        for changes in ({"poll_enabled": False}, {"command": []}):
            with patch.dict(self.project.work_items.vcs, changes), self.assertRaises(Denied):
                self.block(str(changes))
        self.publication.path("receipt").unlink()  # dispatched, uncertain, not completed
        with self.assertRaises(Denied):
            self.block("uncertain")

    def test_moved_branch_is_never_used_instead_of_receipt_sha(self):
        item = self.block()
        # Adapter serves only the newer head: even all-green is unresolved.
        result, reader = self.poll(self.rows(sha="d" * 40))
        self.assertEqual(result["observed"], 0)
        reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        result, _ = self.poll()
        self.assertEqual(result["observed"], 1)
        self.assertEqual(ci_waits.pending(self.store, "worker")[0]["sha"], SHA)
        self.assertEqual(self.store.get(item["id"]), item)

    def test_only_full_unique_declared_terminal_set_resolves(self):
        item = self.block()
        good = self.rows()
        cases = [[], good[:1], [good[0], {**good[1], "state": "pending"}],
                 [good[0], {**good[1], "state": "unknown"}], good + [good[0]],
                 good + [{**good[0], "sha": "d" * 40}],
                 [good[0], {**good[1], "sha": "d" * 40}]]
        for rows in cases:
            with self.subTest(rows=rows):
                result, _ = self.poll(rows)
                self.assertEqual(result["observed"], 0)
                self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        # Unrelated run conclusions do not block an exact check wait.
        unrelated = {"run_id": "other-run", "sha": SHA, "status": "completed", "conclusion": "cancelled"}
        extra = {"check": "other", "state": "pending", "sha": SHA}
        result, _ = self.poll(good + [extra], reader=Mock(return_value={
            "checks": good + [extra], "runs": [unrelated]}))
        self.assertEqual(result["observed"], 1)
        self.assertEqual(ci_waits.pending(self.store, "worker")[0]["conclusion"], "success")
        self.assertEqual(self.store.get(item["id"])["status"], "blocked")

    def test_a_requested_run_is_followed_to_its_end_without_a_waiter(self):
        pub = self.receipt["publication_id"]
        workflow = "unwaited"
        identity = ci_requests.request_id(pub, SHA, [workflow])
        ledger = ci_requests.CiRequests(self.project.root, self.config.ci_requests)
        ledger.mark_dispatch(identity, {
            **ci_binding(identity, pub), "sha": SHA, "workflows": [workflow],
            "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []})
        ledger.record_outcome(identity, {
            **ci_binding(identity, pub), "sha": SHA, "workflows": [workflow],
            "requested_at": "2026-10-20T00:01:00+00:00", "attempt": 1, "covered": [],
            "runs": [{"workflow": workflow, "run_id": workflow, "head_sha": SHA,
                      "url": "https://ci.invalid/unit"}]})
        run = {"run_id": workflow, "sha": SHA, "status": "completed", "conclusion": "failure"}
        result, _ = self.poll(rows=[], reader=Mock(return_value={"checks": [], "runs": [run]}))
        # Nothing waits for it, so the durable request record is the evidence:
        # the run is observed by identity and the sealed conclusion retires it.
        self.assertEqual(result["errors"], [])
        self.assertEqual(list(ledger.active()), [])
        _, record = ledger.attempt_records(identity)
        self.assertEqual(record["terminal"]["conclusion"], "failure")

    def test_request_bound_poll_retains_all_covered_check_results(self):
        for conclusion, state, expected in (("cancelled", None, "failure"),
                                            ("failure", "cancelled", "failure"),
                                            ("success", "missing", "failure"),
                                            ("success", "queued", "failure"),
                                            ("failure", "success", "failure"),
                                            ("success", "foreign", "failure"),
                                            ("success", "success", "success")):
            with self.subTest(conclusion=conclusion, state=state):
                self.request_bound_result(conclusion, state, expected)

    def request_bound_result(self, conclusion, state, expected):
        pub = self.receipt["publication_id"]
        workflow = f"unit-{conclusion}-{state}"
        seed = self.store.create(actor="worker", idempotency_key=workflow,
                                 title="Request covered CI")["record"]["work_item"]
        covered = {"id": seed["id"], "rev": seed["rev"], "kind": "ci",
                   "publication_id": pub, "branch": "published", "sha": SHA,
                   "checks": ["unit"]}
        identity = ci_requests.request_id(pub, SHA, [workflow])
        marker = {**ci_binding(identity, pub), "sha": SHA, "workflows": [workflow],
                  "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1,
                  "covered": [covered]}
        ledger = ci_requests.CiRequests(self.project.root, self.config.ci_requests)
        ledger.mark_dispatch(identity, marker)
        ledger.record_outcome(identity, {
            **ci_binding(identity, pub), "sha": SHA, "workflows": [workflow],
            "requested_at": "2026-10-20T00:01:00+00:00", "attempt": 1,
            "covered": [covered],
            "runs": [{"workflow": workflow, "run_id": workflow, "head_sha": SHA,
                      "url": "https://ci.invalid/unit"}]})
        item = self.store.transition(
            seed["id"], expected_rev=seed["rev"], status="blocked", actor="worker",
            wait={**self.wait, "checks": ["unit"], "request_id": identity})
        check = {"check": "unit", "sha": SHA, "state": "success"}
        run = {"run_id": workflow, "sha": SHA, "status": "completed", "conclusion": conclusion}
        if state is None:
            for extra in ({}, {"runs": [dict(run, sha="d" * 40)]},
                          {"runs": [dict(run, status="in_progress", conclusion=None)]},
                          {"runs": [{k: v for k, v in run.items() if k != "status"}]},
                          {"runs": [run, run]}, {"runs": [dict(run, status="queued")]}):
                with self.subTest(extra=extra):
                    result, _ = self.poll(reader=Mock(return_value={ "checks": [dict(check, run=workflow)], **extra}))
                    self.assertEqual(result["observed"], 0)
        checks = [dict(check, state=state)] if state else []
        if state == "foreign":
            checks = [dict(check, run="another-run")]
        # A settled request names an absent check instead of returning no rows;
        # retain the separate provider-reported name for the holder to replan.
        reported_name = "Offline checks / core (ubuntu-24.04, 3.11)"
        reported = {"check": reported_name, "sha": SHA, "state": "success", "run": workflow}
        adapter_checks = [reported] if state in (None, "missing") else checks
        coverage_checks = ([{"check": "unit", "sha": SHA, "state": "missing", "terminal": True}]
                           if state in (None, "missing") else
                           checks if state in ("success", "cancelled") else [])
        self.clock += 30
        with patch("mizu_development.vcs.invoke", return_value={"checks": adapter_checks, "runs": [run]}):
            data = vcs_responses.read_via(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        self.assertNotIn("runs", data)
        with patch("mizu.host_drivers.invoke", return_value={"checks": adapter_checks, "runs": [run]}):
            result = ci_waits.poll(self.config, self.project, self.state, now=self.clock, interval=15)
        self.assertEqual(result["observed"], 1)
        payload = self.terminal_payload(item)
        self.assertEqual(payload["request_id"], identity)
        delivered, = work_wait_results.mirror_pending(self.project)
        self.assertEqual(json.loads(delivered["body"]["detail"]), payload)
        self.assertEqual(payload["conclusion"], expected)
        self.assertEqual(payload["request_runs"], [
            {"run_id": workflow, "status": "completed",
             "conclusion": "success" if conclusion == "success" else "failure"}])
        self.assertEqual(payload["request_coverage"], [{
            "work_item": item["id"], "rev": item["rev"], "checks": coverage_checks}])
        if state in (None, "missing"):
            self.assertEqual(payload["reported_checks"], [{
                "check": reported_name, "state": "success", "run": workflow}])
            self.assertFalse(payload["reported_checks_truncated"])

    def test_terminal_failure_wakes_and_only_explicit_receipt_stops_replay(self):
        item = self.block(actor="reviewer")
        result, _ = self.poll([self.rows()[0], {**self.rows()[1], "state": "failure"}])
        self.assertEqual(result["observed"], 1)
        context = self.delivery_context("reviewer")
        events = context.wait_events
        self.assertEqual((len(events), events[0]["conclusion"], events[0]["rev"]), (1, "failure", 2))
        self.assertEqual(events[0]["publication_id"], self.publication.id)
        self.assertEqual(events[0]["trust"], "external-untrusted")
        self.assertEqual(events[0]["checks"][1]["run"], "run-unit")
        self.assertTrue(_role_events_due(self.project, "reviewer"))
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        result, reader = self.poll()
        self.assertEqual(result["polled"], 0)
        reader.assert_not_called()
        self.acknowledge_delivery(context)
        self.acknowledge_delivery(context)
        self.assertEqual(ci_waits.pending(self.store, "reviewer"), [])
        self.assertFalse(_role_events_due(self.project, "reviewer"))
        self.assertEqual(self.store.get(item["id"]), item)

    def test_nonworker_dispatch_preserves_shared_ci_delivery_and_rechecks_waiter(self):
        item = self.block(actor="reviewer")
        self.poll()
        role = dataclasses.replace(self.config.roles["reviewer"], on_change=False, event_wakes=("wait",))
        engine = Engine(self.config, driver=ScriptDriver())

        def dispatch():
            return engine._dispatch_state(self.project, "reviewer", role, event_trigger=True)

        # The speculative check may admit the role but must not publish
        # delivery evidence before it has acquired admission.
        self.assertEqual(engine._preflight_skip(self.project, role, "reviewer", True, None),
                         (True, None))
        shared = ci_waits.shared_store(self.store)
        identity = ci_waits._delivery_id(item["id"], item["rev"])
        self.assertIsNone(shared.lookup(identity))
        expected = dispatch()
        self.assertEqual(shared.lookup(identity)[1], expected["wait_manifests"]["ci"][0].record_digest)
        replay = dispatch()
        for attempt in (expected, replay):
            self.assertEqual(attempt["_dispatch"].admission, "wait")
        self.assertEqual(replay["wait_events"], expected["wait_events"])
        self.assertEqual(replay["wait_manifests"], expected["wait_manifests"])
        self.assertEqual([event["work_item"] for event in expected["wait_events"]], [item["id"]])
        opened = self.store.transition(item["id"], expected_rev=item["rev"], status="open",
                                       actor="reviewer", reason="receipt_route_terminal: process CI")
        self.store.transition(item["id"], expected_rev=opened["rev"], status="doing", actor="reviewer")
        current = dispatch()
        self.assertEqual(current["skip"]["skipped"], "no-event")
        self.assertEqual(dispatch(), current)

    def test_runtime_replays_unselected_explicit_ci_delivery(self):
        item = self.block("replay", actor="reviewer")
        engine = Engine(self.config, driver=ScriptDriver())
        engine.run(self.project, "reviewer")
        self.poll(self.rows(state="success"))
        first = engine.run(self.project, "reviewer")
        self.assertEqual(first["status"], "completed")
        first_event = read_json(self.project.root / "runs" / first["run"] / "wait-events.json")["events"][0]
        self.assertIn("ack_token", first_event)
        self.assertEqual(first_event["work_item"], item["id"])
        self.assertEqual(first_event["conclusion"], "success")
        self.assertEqual(self.store.get(item["id"]), item)
        self.assertEqual(ci_waits.pending(self.store, "reviewer"), [first_event])

        second = engine.run(self.project, "reviewer")
        self.assertEqual(second["status"], "completed")
        second_event = read_json(self.project.root / "runs" / second["run"] / "wait-events.json")["events"][0]
        self.assertEqual(second_event, first_event)
        self.assertEqual(ci_waits.pending(self.store, "reviewer"), [first_event])

    def test_stale_observation_and_old_token_cannot_ack_reopened_waiter(self):
        item = self.block()
        def changed_reader(*args):
            self.store.transition(item["id"], expected_rev=2, status="open", actor="worker")
            self.store.transition(item["id"], expected_rev=3, status="blocked", actor="worker", wait=self.wait)
            return {"checks": self.rows()}
        result, _ = self.poll(reader=changed_reader)
        self.assertEqual(result["observed"], 0)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        self.poll()
        old_context = self.delivery_context("worker")
        old = old_context.wait_events
        self.assertEqual(len(old), 1)
        opened = self.store.transition(item["id"], expected_rev=4, status="open", actor="worker",
                                       reason="receipt_route_terminal: reassign CI review")
        doing = self.store.transition(item["id"], expected_rev=opened["rev"], status="doing", actor="reviewer")
        current = self.store.transition(item["id"], expected_rev=doing["rev"], status="blocked", actor="worker", wait=self.wait)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        self.assertEqual(ci_waits.pending(self.store, "reviewer"), [])
        self.assert_ack_denied(old_context, old)
        self.poll()
        fresh_context = self.delivery_context("reviewer")
        fresh = fresh_context.wait_events
        self.assertEqual(fresh[0]["rev"], current["rev"])
        self.assertNotEqual(fresh[0]["evidence_digest"], old[0]["evidence_digest"])
        self.assert_ack_denied(old_context, old)
        self.assertEqual(ci_waits.pending(self.store, "reviewer"), fresh)

    def test_superseded_receipt_wait_retires_only_after_last_delivery_pin(self):
        independent = self.block("independent", actor="reviewer")
        item = self.block()
        shared = ci_waits.shared_store(self.store)
        self.poll()
        independent_delivery = self.delivery_context("reviewer").wait_events
        survivor, = independent_delivery
        self.assertEqual(survivor["work_item"], independent["id"])
        survivor_path = self.project.root / shared.record_name(survivor["record_id"])
        survivor_bytes = survivor_path.read_bytes()
        for pin_count in (1, 0, 2):
            old = self.delivery_context()
            entry, = old.wait_manifests["ci"]
            record, receipt = self.delivery_paths(entry)
            evidence = ci_waits._path(self.store, item)
            evidence_bytes = evidence.read_bytes()
            pins = [self.delivery_context() for _ in range(pin_count)]
            for pin in pins:
                delivery_settlement.register(pin)
            self.assertFalse(receipt.exists())
            self.assertTrue(record.is_file())
            with patch.object(type(shared), "records", side_effect=AssertionError("scanned shared records")):
                opened = self.store.transition(item["id"], expected_rev=item["rev"], status="open", actor="worker",
                                               reason="receipt_route_terminal: continue after CI")
            # A same-unit waiter change leaves this frozen delivery acknowledgeable,
            # without making the obsolete source eligible for a new delivery.
            for pin in pins:
                self.assertTrue(record.is_file())
                token, = [entry.ack_token for entry in pin.wait_manifests["ci"]]
                finished = {"outcome": "continue", "summary": "Acknowledge delivered CI result",
                            "state": "Now: CI result acknowledged.\nNext: Continue work.",
                            "next_step": "Continue the remaining work",
                            "ack_events": [token]}
                pin.role = dataclasses.replace(pin.role, capabilities=(*pin.role.capabilities, "finish"))
                self.assertEqual(pin.handle("finish", finished), {"sealed": True})
                delivery_settlement.begin(pin, finished)
                work_wait_results.complete(pin, "ci", finished)
                self.assertTrue(shared.received("worker", entry.record_id, entry.record_digest))
                self.assertEqual(self.store.get(item["id"]), opened)
                delivery_settlement.succeeded(pin, "ci")
                delivery_settlement.finalized(pin)
                pin.closed = True
                delivery_settlement.closed(pin)
            self.assert_absent(record, receipt)
            self.assert_ack_denied(old)
            with self.assertRaisesRegex(Denied, "Missing or changed wait delivery"):
                delivery_settlement.register(old)
            self.assertEqual(evidence.read_bytes(), evidence_bytes)
            self.assertEqual(Publication.read_receipt(self.project.root, self.publication.id), self.receipt)
            self.assertEqual(survivor_path.read_bytes(), survivor_bytes)
            self.assertEqual(ci_waits.pending(self.store, "reviewer"), independent_delivery)
            self.assertEqual(self.store.current(independent["id"]), independent)
            if pin_count != 2:
                item = self.store.transition(item["id"], expected_rev=opened["rev"], status="blocked",
                                             actor="worker", wait=self.wait)
                self.poll()

    def settle_delivery(self, context, entry):
        delivery_settlement.begin(context, {"ack_events": [entry.ack_token]})
        delivery_settlement.succeeded(context, "ci")
        delivery_settlement.finalized(context)
        context.closed = True

    def receipted_wait(self):
        self.poll()
        context, entry = self.delivery_entry()
        self.acknowledge_delivery(context)
        shared = ci_waits.shared_store(self.store)
        envelope, receipt = self.delivery_paths(entry)
        self.assertTrue(envelope.is_file() and receipt.is_file())
        return context, envelope, receipt

    def interrupted_ci_supersession(self, label="interruption"):
        seed = self.store.create(actor="worker", idempotency_key=label, title="Observe CI")["record"]["work_item"]
        self.store.transition(seed["id"], expected_rev=1, status="doing", actor="worker", wait=self.wait)
        old, envelope, receipt = self.receipted_wait()
        retry = {"expected_rev": 2, "status": "doing", "actor": "worker", "wait": {**self.wait, "checks": ["unit"]}}
        with patch.object(ci_waits, "retire_waiter", side_effect=OSError("interrupted after commit")):
            with self.assertRaisesRegex(OSError, "interrupted after commit"):
                self.store.transition(seed["id"], **retry)
        current = self.store.get(seed["id"])
        self.assertEqual(current["rev"], 3)
        self.assertTrue(envelope.is_file() and receipt.is_file())
        return current, retry, old, envelope, receipt

    def check_ci_retirement_replay(self, *, stale_retry, label="interruption"):
        current, retry, old, envelope, receipt = self.interrupted_ci_supersession(label)
        shared = ci_waits.shared_store(self.store)
        with patch.object(type(shared), "records", side_effect=AssertionError("scanned shared records")):
            if stale_retry:
                forget_work_view(self.project.root)
                self.poll()
                before, = self.delivery_context().wait_events
                live_envelope = self.project.root / shared.record_name(before["record_id"])
                live_bytes = live_envelope.read_bytes()
                with self.assertRaisesRegex(Denied, "Work item changed"):
                    self.store.transition(current["id"], **retry)
                self.assertEqual(self.store.get(current["id"]), current)
                self.assertEqual(live_envelope.read_bytes(), live_bytes)
                self.assertEqual(ci_waits.pending(self.store, "worker"), [before])
            else:
                current = self.store.transition(current["id"], expected_rev=current["rev"],
                                                status="doing", actor="worker", wait=self.wait)
                self.poll()
        self.assert_absent(envelope, receipt)
        fresh = self.delivery_context()
        event, = fresh.wait_events
        self.assertEqual(event["rev"], current["rev"])
        self.assert_ack_denied(old)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [event])
        self.acknowledge_delivery(fresh)
        self.assertFalse(ci_waits.pending(self.store, "worker"))

    def test_retirement_missed_after_commit_replays_on_stale_or_later_transition(self):
        for stale_retry in (True, False):
            with self.subTest(stale_retry=stale_retry):
                self.check_ci_retirement_replay(stale_retry=stale_retry, label=f"interruption-{stale_retry}")

    def test_resumed_ci_wait_rechecks_reachability_before_reblocking(self):
        blocked = self.block("resumed-impossible")
        with patch.object(ci_waits, "unreachable", return_value=None):
            resumed = self.store.transition(blocked["id"], expected_rev=blocked["rev"],
                                            status="doing", actor="worker", reason="Resume")
        unreachable = "published head is no longer reachable"
        with patch.object(ci_waits, "unreachable", return_value=unreachable) as probe:
            with self.assertRaisesRegex(Denied, "Reopen blocked work with a reason"):
                self.store.transition(resumed["id"], expected_rev=resumed["rev"],
                                      status="blocked", actor="worker", wait=self.wait)
        self.assertEqual(probe.call_args.args[1]["rev"], blocked["rev"])
        with patch.object(self.store, "_transition_hints", return_value={}):
            with self.assertRaisesRegex(Denied, "the blocked wait changed"):
                self.store.transition(resumed["id"], expected_rev=resumed["rev"],
                                      status="blocked", actor="worker", wait=self.wait)
        self.assertEqual(self.store.get(resumed["id"]), resumed)

    def test_receipt_wait_selection_does_not_replay_a_long_history(self):
        seed = self.store.create(actor="worker", idempotency_key="long-receipt-wait",
                                 title="Long receipt waiter")["record"]["work_item"]
        current = self.store.transition(seed["id"], expected_rev=seed["rev"], status="doing",
                                        actor="worker", wait=self.wait)
        history_template = {**current, "wait": None}
        fill_history(self.store, history_template, current["rev"] + 100)
        current = self.store.transition(seed["id"], expected_rev=current["rev"] + 99,
                                        status="doing", actor="worker", wait=self.wait)
        selected = None
        for _ in range(4):
            selected = self.store.receipt_wait_items(wait_kinds=ci_waits.KINDS, holder="worker")
            if selected is not None:
                break
        self.assertIsNotNone(selected)
        with patch.object(self.store, "_head_record", side_effect=AssertionError("full replay")), \
                patch.object(self.store, "current", side_effect=AssertionError("full current-view reload")):
            items = list(selected)
        self.assertEqual([(item["id"], item["rev"]) for item in items], [(seed["id"], current["rev"])])

    def test_receipt_wait_selection_uses_page_records_across_pages(self):
        first = self.block("receipt-page-first")
        second = self.block("receipt-page-second")
        with patch("mizu_development.work_queue_store.work_bounds.MAX_PAGE_ROWS", 1):
            selected = self.store.receipt_wait_items(wait_kinds=ci_waits.KINDS, holder="worker")
            self.assertIsNotNone(selected)
            with patch.object(self.store, "current", side_effect=AssertionError("current view reload")):
                items = list(selected)
        self.assertEqual([item["id"] for item in items], sorted([first["id"], second["id"]]))

    def test_suppressed_retirement_io_error_replays_on_later_transition(self):
        seed = self.store.create(actor="worker", idempotency_key="suppressed-retire",
                                 title="Observe CI")["record"]["work_item"]
        current = self.store.transition(seed["id"], expected_rev=1, status="doing", actor="worker", wait=self.wait)
        old, envelope, receipt = self.receipted_wait()
        original = wait_delivery.retire
        calls = 0

        def fail_once(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError("temporary retirement failure")
            return original(*args, **kwargs)

        with patch.object(wait_delivery, "retire", side_effect=fail_once):
            current = self.store.transition(current["id"], expected_rev=current["rev"],
                                            status="blocked", actor="worker",
                                            wait={**self.wait, "checks": ["unit"]})
            self.assertEqual(current["rev"], 3)
            self.assertTrue(envelope.is_file() and receipt.is_file())
            current = self.store.transition(current["id"], expected_rev=current["rev"],
                                            status="open", actor="worker",
                                            reason="receipt_route_terminal: continue after CI")
        self.assertEqual(calls, 2)
        self.assert_absent(envelope, receipt)
        self.assert_ack_denied(old)
        self.assertEqual(self.store.current(current["id"]), current)


    def test_registration_rollback_and_retry_through_supersession(self):
        item = self.block()
        shared = ci_waits.shared_store(self.store)
        self.poll()
        ctx, entry = self.delivery_entry()
        record, receipt = self.delivery_paths(entry)
        pin = (self.project.root / wait_delivery.reference_name(entry.record_id) / ctx.run_dir.name)
        settlement_path = (self.project.root / delivery_settlement.DIRECTORY / (ctx.run_dir.name + ".json"))
        self.assertTrue(record.is_file())
        self.assert_absent(pin, settlement_path)
        for fault in (patch.object(wait_delivery, "sync_dir", side_effect=OSError("pin sync")),
                      patch.object(delivery_settlement, "_write", side_effect=OSError("write failure"))):
            with fault, self.assertRaises(OSError):
                delivery_settlement.register(ctx)
            self.assert_absent(settlement_path, pin)
            self.assertIsNone(getattr(ctx, "delivery_settlement_run", None))
            self.assertTrue(record.is_file())
        # A later registration for the same manifest succeeds and pins again.
        delivery_settlement.register(ctx)
        self.assertTrue(settlement_path.is_file())
        self.assertTrue(pin.is_dir())
        self.assertTrue(record.is_file())
        evidence = ci_waits._path(self.store, item)
        evidence_bytes = evidence.read_bytes()
        self.acknowledge_delivery(ctx)
        self.assertTrue(record.is_file() and receipt.is_file())
        # A supersession commits the retired witness but the live pin blocks
        # release; no global shared-record scan is used.
        with patch.object(type(shared), "records", side_effect=AssertionError("scanned shared records")):
            self.store.transition(item["id"], expected_rev=item["rev"], status="open", actor="worker",
                                  reason="receipt_route_terminal: continue after CI")
        self.assertTrue(record.is_file() and receipt.is_file())
        self.assertTrue(settlement_path.is_file())
        # The live manifest still pins the exact envelope; the same unit can
        # acknowledge that delivery after the waiter has moved.
        self.acknowledge_delivery(ctx)
        self.assertTrue(shared.received("worker", entry.record_id, entry.record_digest))
        # Terminal close of the live execution releases the sole pin and
        # completes the deferred retirement.
        self.settle_delivery(ctx, entry)
        with patch.object(type(shared), "records", side_effect=AssertionError("scanned shared records")):
            delivery_settlement.closed(ctx)
        self.assert_absent(settlement_path, record, receipt)
        self.assert_ack_denied(ctx)
        with self.assertRaisesRegex(Denied, "Missing or changed wait delivery"):
            delivery_settlement.register(ctx)
        self.assertEqual(evidence.read_bytes(), evidence_bytes)
        self.assertEqual(Publication.read_receipt(self.project.root, self.publication.id), self.receipt)

    def superseded_delivery(self):
        item = self.block()
        self.poll()
        live = self.delivery_context()
        delivery_settlement.register(live)
        entry, = live.wait_manifests["ci"]
        record, receipt = self.delivery_paths(entry)
        self.acknowledge_delivery(live)
        self.store.transition(item["id"], expected_rev=item["rev"], status="open", actor="worker",
                              reason="receipt_route_terminal: continue after CI")
        self.settle_delivery(live, entry)
        forward = self.project.root / delivery_settlement.DIRECTORY / (live.run_dir.name + ".json")
        return live, entry, record, receipt, forward

    def test_interrupted_release_replays_from_forward_record(self):
        for mode in ("unpin", "directory-sync"):
            if mode != "unpin":
                self.setUp()
            with self.subTest(mode=mode):
                live, entry, record, receipt, settlement_path = self.superseded_delivery()
                shared = ci_waits.shared_store(self.store)
                pin = self.project.root / wait_delivery.reference_name(entry.record_id) / live.run_dir.name
                if mode == "unpin":
                    with patch.object(wait_delivery, "release", side_effect=OSError("injected unpin failure")):
                        with self.assertRaises(OSError):
                            delivery_settlement.closed(live)
                    # The interrupted release must keep its recovery record: the forward
                    # row, pin and envelope all remain for a replay without a global scan.
                    self.assertTrue(settlement_path.is_file())
                    self.assertTrue(pin.is_dir())
                    self.assertTrue(record.is_file() and receipt.is_file())
                    with patch.object(type(shared), "records",
                                      side_effect=AssertionError("scanned shared records")):
                        delivery_settlement.cleanup(self.project, live.run_dir.name)
                    self.assert_absent(settlement_path, pin, record, receipt)
                    # A second replay after durable release is a no-op.
                    with patch.object(type(shared), "records",
                                      side_effect=AssertionError("scanned shared records")):
                        delivery_settlement.cleanup(self.project, live.run_dir.name)
                    self.assertFalse(settlement_path.exists())
                    self.assert_ack_denied(live)
                else:
                    ref_parent = self.project.root / wait_delivery.REFERENCES
                    group = self.project.root / wait_delivery.reference_name(entry.record_id)
                    original_sync = wait_delivery.sync_dir

                    def fail_reference_parent(path):
                        if Path(path) == ref_parent:
                            raise OSError("injected retirement directory sync failure")
                        return original_sync(path)

                    with patch.object(wait_delivery, "sync_dir", side_effect=fail_reference_parent):
                        with self.assertRaisesRegex(OSError, "retirement directory sync"):
                            delivery_settlement.closed(live)
                    # Source deletion is durable, but the forward registration remains the
                    # replay key until the reference-directory absence is flushed.
                    self.assertTrue(settlement_path.is_file())
                    self.assert_absent(group, record, receipt)
                    replayed = []

                    def observe_retry_sync(path):
                        if Path(path) == ref_parent:
                            replayed.append(Path(path))
                        return original_sync(path)

                    with patch.object(wait_delivery, "sync_dir", side_effect=observe_retry_sync):
                        delivery_settlement.cleanup(self.project, live.run_dir.name)
                    self.assertEqual(replayed, [ref_parent])
                    self.assert_absent(settlement_path, group)

    def test_interrupted_predispatch_pin_reclaimed_on_supersession(self):
        item = self.block()
        shared = ci_waits.shared_store(self.store)
        self.poll()
        ctx, entry = self.delivery_entry()
        record, receipt = self.delivery_paths(entry)
        group = self.project.root / wait_delivery.reference_name(entry.record_id)
        orphan_run = uuid.uuid4().hex
        forward = (self.project.root / delivery_settlement.DIRECTORY / (orphan_run + ".json"))
        self.assertTrue(record.is_file())
        self.assertFalse(forward.exists())
        # Simulate a crash between reverse-index pin and forward-row commit:
        # the pin exists without any durable forward registration.
        wait_delivery._pin(shared, orphan_run, entry.record_id)
        orphan_pin = group / orphan_run
        self.assertTrue(orphan_pin.is_dir())
        self.assertFalse(forward.exists())
        # Supersession must reclaim the interrupted pin using only this
        # delivery's run IDs, never a historical SharedRecords scan.
        with patch.object(type(shared), "records", side_effect=AssertionError("scanned shared records")):
            self.store.transition(item["id"], expected_rev=item["rev"], status="open", actor="worker",
                                  reason="receipt_route_terminal: continue after CI")
        self.assert_absent(orphan_pin, group, record, receipt, forward)

    def test_poll_streams_duplicate_waiters_without_retaining_a_waiter_list(self):
        template = self.block()
        live = weakref.WeakValueDictionary()
        class TrackedItem(dict):
            pass
        def items(_store):
            for i in range(1000):
                item = TrackedItem(template)
                live[i] = item
                # Only the generator and current loop item may remain live,
                # independently of how many duplicate waiters were scanned.
                self.assertLessEqual(len(live), 3)
                yield item
        with patch.object(ci_waits, '_items', new=items), \
                patch.object(ci_waits, '_evidence', new=lambda *_args, **_kwargs: None):
            result, reader = self.poll(rows=[])
        reader.assert_called_once()
        self.assertEqual((result['polled'], result['observed']), (1, 0))
        self.assertEqual(len(live), 0)

    def test_duplicate_pair_waiters_share_read_with_separate_declared_set_evidence(self):
        first = self.block("unit", wait={**self.wait, "checks": ["unit"]})
        second = self.block("lint", actor="reviewer", wait={**self.wait, "checks": ["lint"]})
        pending = self.block("missing", wait={**self.wait, "checks": ["absent"]})
        result, reader = self.poll(rows=self.rows()[:1] + self.rows("failure")[1:])
        reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        self.assertEqual(result["polled"], 1)
        self.assertEqual(result["observed"], 2)
        for item, name, conclusion in ((first, "unit", "failure"), (second, "lint", "success")):
            event = self.terminal_payload(item)
            self.assertEqual(event["work_item"], item["id"])
            self.assertEqual(event["holder"], item["holder"])
            self.assertEqual([row["check"] for row in event["checks"]], [name])
            self.assertEqual(event["conclusion"], conclusion)
            self.assertEqual(self.store.get(item["id"]), item)
        self.assertIsNone(ci_waits.terminal_evidence(self.store, pending))
        self.assertNotEqual(self.terminal_payload(first)["evidence_digest"],
                            self.terminal_payload(second)["evidence_digest"])

    def test_duplicate_pair_failed_oversized_and_partial_reads_never_fan_out_evidence(self):
        items = [self.block(str(i)) for i in range(4)]
        bad = [Denied("private error"), {"checks": self.rows() * 513},
               *({"checks": self.rows(), **extra} for extra in (
                   {"complete": False}, {"truncated": True}, {"scan_stopped": True},
                   {"cursor": "more"}, {"sha": "e" * 40}, {"branch": "other"})),
               {"checks": self.rows("unknown")}]
        for response in bad:
            with self.subTest(response_type=type(response).__name__):
                reader = Mock(side_effect=response) if isinstance(response, Exception) else Mock(return_value=response)
                result, _ = self.poll(reader=reader)
                reader.assert_called_once()
                self.assertEqual(result["polled"], 1)
                self.assertEqual(result["observed"], 0)
                self.assertLessEqual(len(result["errors"]), self.config.vcs["poll_max_ci_wait_targets"])
                self.assertEqual(self.state["ci_wait_cursor"], ["published", SHA])
                self.assertTrue(all(ci_waits.terminal_evidence(self.store, item) is None for item in items))

    def test_bounded_rotation_throttle_errors_and_shared_state(self):
        for i in range(5):
            publication, _ = self.published(f"{i:040x}", code_digest="c" * 64, files={}, sha=f"{i:040x}")
            self.block(str(i), wait={"kind": "ci", "publication_id": publication.id, "checks": [str(i)]})
        # Unrecognized persisted state is not silently accepted or reset.
        invalid_cursor = {"unrecognized": True}
        refresh_poll_state(self.state, {"ci_wait_cursor": invalid_cursor})
        invalid, invalid_reader = self.poll()
        self.assertEqual(invalid, {"event": "ci_wait_poll", "ok": False, "error": "invalid"})
        invalid_reader.assert_not_called()
        self.assertEqual(self.state["ci_wait_cursor"], invalid_cursor)
        self.assertEqual(self.state["last_ci_wait_poll"], self.clock)
        refresh_poll_state(self.state, {"ci_wait_cursor": None})
        seen = []
        def reader(settings, op, params):
            seen.append((params["branch"], params["sha"]))
            if len(seen) == 1:
                raise Denied("unavailable")
            return {"checks": []}
        for _ in range(3):
            result, _ = self.poll(reader=reader)
            self.assertEqual(result["polled"], 2)
        self.assertEqual(set(seen), {("published", f"{i:040x}") for i in range(5)})
        self.assertIsNone(ci_waits.poll(self.config, self.project, self.state,
                                       now=self.clock, interval=15, reader=reader))
        shared = {k: self.state[k] for k in ("last_ci_wait_poll", "ci_wait_cursor")}
        resumed = {}
        refresh_poll_state(resumed, shared)
        self.assertEqual({k: resumed[k] for k in shared}, shared)
        self.assertIsNone(ci_waits.poll(self.config, self.project, resumed, now=self.clock, interval=15, reader=reader))

    def test_writer_result_queue_wakes_after_done_but_control_gates_still_hold(self):
        self.block()
        snap = {**self.project.snapshots.get(), "outcome": "done",
                "wake_generation": self.project.control()["wake_generation"]}
        self.assertFalse(should_run(self.project, snap, role_name="worker"))
        self.poll()
        work_wait_results.mirror_pending(self.project)
        self.assertTrue(should_run(self.project, snap, role_name="worker"))
        for control in ({"paused": True}, {"draining": True}, {"armed": False}):
            self.project.set_control(armed=True, paused=False, draining=False)
            self.project.set_control(**control)
            self.assertFalse(should_run(self.project, snap, role_name="worker"))
        self.project.set_control(armed=True, paused=False, draining=False)
        self.assertFalse(_role_events_due(self.project, "worker"))  # Not a second shared wake.
        self.assertTrue(should_run(self.project, snap, role_name="worker"))
        self.assertEqual(open_pages.page_ready(self.store, role_name="worker")["total"], 1)

    def test_poll_project_persists_ci_wait_state(self):
        self.block()
        with patch("mizu_development.vcs_poll.poll_upstream", return_value=None), \
                patch("mizu_development.vcs_poll.poll_ci", return_value=None), \
                patch("mizu_development.vcs_poll.poll_proposals", return_value=None), \
                patch("mizu_development.vcs_responses.read_via_driver", return_value={"checks": self.rows()}) as reader:
            events = poll_project_vcs(self.config, self.project, {}, now=1000, interval=15)
        self.assertEqual(events[0]["observed"], 1)
        reader.assert_called_once()
        shared = read_json(self.project.root / "vcs-poll.json")
        self.assertEqual(shared["last_ci_wait_poll"], 1000)
        self.assertEqual(shared["ci_wait_cursor"], ["published", SHA])

    def test_default_reader_preserves_mismatched_duplicate_rows(self):
        self.block()
        rows = self.rows() + [{**self.rows()[0], "sha": "d" * 40}]
        with patch("mizu.host_drivers.invoke", return_value={"checks": rows}) as adapter:
            result = ci_waits.poll(self.config, self.project, {}, now=1000, interval=15)
        self.assertEqual(result["observed"], 0)
        self.assertEqual(adapter.call_args.args[2], {"op": "status", "branch": "published", "sha": SHA})
        # Existing exact-SHA tool behavior remains filtered.
        with patch("mizu_development.vcs.invoke", return_value={"checks": rows}):
            data = vcs_responses.read_via(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        self.assertEqual(len(data["checks"]), 2)

    def test_large_valid_set_and_evidence_bounds(self):
        names = [str(i).zfill(2) + "😀" * 4 for i in range(64)]
        item = self.block(wait={**self.wait, "checks": names})
        rows = [{"check": c, "state": "success", "sha": SHA, "run": "😀" * 128} for c in names]
        result, _ = self.poll(rows)
        self.assertEqual(result["observed"], 1)
        event = ci_waits.pending(self.store, "worker")[0]
        self.assertLess(len(canonical(event)), PREVIEW_BYTES)
        self.assertLessEqual(len(canonical(item["wait"]["checks"])), ci_waits.MAX_CHECK_SET_BYTES)
        self.assertLessEqual(len(canonical(self.store.page_open()["items"][0])), 8192)
        self.assertEqual(self.store.page_open()["items"][0]["id"], item["id"])

    def test_bounded_delivery_and_partial_explicit_ack_replay(self):
        items = [self.block(str(i)) for i in range(3)]
        self.poll()
        self.poll()
        context = self.delivery_context(limit=2)
        page = context.wait_events
        self.assertEqual(len(page), 2)
        self.acknowledge_delivery(context, [page[1]])
        remaining = ci_waits.pending(self.store, "worker")
        self.assertEqual(len(remaining), 2)
        self.assertEqual(remaining[0], page[0])
        self.assertNotIn(page[1], remaining)
        self.assertTrue(all(self.store.get(i["id"])["status"] == "blocked" for i in items))

    def test_oversized_evidence_is_not_delivery_or_a_poll_crash(self):
        item = self.block()
        write_json(ci_waits._path(self.store, item), {"padding": "x" * PREVIEW_BYTES})
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        result = self.poll_failed()
        snap = {**self.project.snapshots.get(), "outcome": "done",
                "wake_generation": self.project.control()["wake_generation"]}
        self.assertFalse(should_run(self.project, snap, role_name="worker"))

    def test_failed_evidence_write_blocks_new_delivery_but_not_frozen_ack(self):
        item = self.block()
        with patch("mizu_development.ci_waits.write_json", side_effect=OSError("unwritable")):
            result, _ = self.poll()
        self.assertFalse(result["ok"])
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        self.poll()
        context = self.delivery_context()
        event = context.wait_events[0]
        path = ci_waits._path(self.store, item)
        record = read_json(path)
        record["conclusion"] = "failure"
        write_json(path, record)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        result = self.poll_failed()
        self.acknowledge_delivery(context)
        entry, = context.wait_manifests["ci"]
        self.assertTrue(ci_waits.shared_store(self.store).received("worker", entry.record_id, entry.record_digest))
        self.assertEqual(list((self.project.root / "evidence" / "ci-waits").glob("*.ack.json")), [])
        self.assertEqual(read_json(path), record)
        self.assertEqual(event["conclusion"], "success")

    def test_corrupt_result_does_not_block_delivery_ack_or_unrelated_poll(self):
        bad, good = [self.block(key) for key in ("bad", "good")]
        self.assertEqual(self.poll()[0]["observed"], 2)
        path = ci_waits._path(self.store, bad)
        record = read_json(path)
        record["conclusion"] = "failure"
        write_json(path, record)
        corrupted = path.read_bytes()

        context = self.delivery_context()
        self.assertEqual([event["work_item"] for event in context.wait_events], [good["id"]])
        self.acknowledge_delivery(context)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])

        third = self.block("third")
        result, reader = self.poll()
        reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        self.assertEqual((result["ok"], result["polled"], result["observed"]), (False, 1, 1))
        # Both streaming passes screen the corrupt immutable evidence.
        self.assertEqual(result["errors"], ["denied", "denied"])
        self.assertNotIn(bad["id"], json.dumps(result))
        fresh_context = self.delivery_context()
        self.assertEqual([event["work_item"] for event in fresh_context.wait_events], [third["id"]])
        self.acknowledge_delivery(fresh_context)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        self.assertEqual(path.read_bytes(), corrupted)
        for item in (bad, good, third):
            self.assertEqual(self.store.get(item["id"]), item)

    def test_evidence_io_errors_are_local_and_poll_errors_are_bounded(self):
        bad = [self.block("unreadable-" + str(i)) for i in range(4)]
        good = self.block("readable")
        original = ci_waits._read

        def unreadable(store, item):
            if item["id"] in {i["id"] for i in bad}:
                raise OSError("unreadable result")
            return original(store, item)

        with patch("mizu_development.ci_waits._read", side_effect=unreadable):
            result, reader = self.poll()
            reader.assert_called_once()
            self.assertEqual((result["ok"], result["polled"], result["observed"]), (False, 1, 1))
            self.assertEqual(len(result["errors"]), self.config.vcs["poll_max_ci_wait_targets"])
            context = self.delivery_context()
            self.assertEqual([event["work_item"] for event in context.wait_events], [good["id"]])
            self.acknowledge_delivery(context)
            self.assertEqual(ci_waits.pending(self.store, "worker"), [])

    def test_missing_receipt_blocks_delivery_but_not_frozen_ack(self):
        self.block(actor="reviewer")
        self.poll()
        context = self.delivery_context("reviewer")
        self.publication.path("receipt").unlink()
        forget_ledger(self.project.root)  # The wait's receipt is validated on rebuild.
        # No new terminal result is delivered without its exact publication
        # receipt, but the already-frozen envelope remains acknowledgeable.
        self.assertEqual(ci_waits.pending(self.store, "reviewer"), [])
        self.acknowledge_delivery(context)
        entry, = context.wait_manifests["ci"]
        self.assertTrue(ci_waits.shared_store(self.store).received("reviewer", entry.record_id, entry.record_digest))
        result, reader = self.poll()
        self.assertFalse(result["ok"])
        self.assertEqual(result["errors"], ["denied"])
        reader.assert_not_called()
        for failure in (Denied("malformed ledger"), OSError("unreadable ledger")):
            with self.subTest(failure=failure):
                with patch.object(self.store, "current_items", side_effect=failure):
                    with self.assertRaises(type(failure)):
                        ci_waits.pending(self.store, "reviewer")
                with patch.object(self.store, "receipt_wait_items", side_effect=failure):
                    result, reader = self.poll()
                self.assertFalse(result["ok"])
                self.assertIn("error", result)
                reader.assert_not_called()

class PublicationCiWaitTests(CiWaitFixture):
    author_roles = ("worker", "reviewer")

    def setUp(self):
        super().setUp()
        self.config = dataclasses.replace(self.config, vcs={**self.config.vcs, "ci_branch": "published"})
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.snapshot = self.project.snapshots.get()
        self.wait = {"kind": "publication_ci", "snapshot_id": self.snapshot["id"], "checks": ["unit", "lint"]}

    def park_with_receipt(self, author="worker", sha=SHA):
        snapshot = self.park_author(author)
        return snapshot, self.external_snapshot_receipt(snapshot, sha=sha)

    def park_author(self, author="worker"):
        snapshots = self.project.snapshots
        self.snapshot = snapshots.create(
            snapshots.capture_files(self.project.workspace), goal=self.project.goal,
            state="Parked without a registered wait", run=None, outcome="wait",
            summary="Await external facts", wake_at=time.time() + 86400,
            wake_generation=self.project.control()["wake_generation"],
            author=author, parent=self.snapshot["id"])
        snapshots.publish(self.snapshot)
        self.wait["snapshot_id"] = self.snapshot["id"]
        return self.snapshot

    def author_fact_detail(self, kind, snapshot, evidence):
        stable_checks = [
            {key: check[key] for key in ("check", "sha", "state", "run") if key in check}
            for check in evidence["checks"]
        ]
        identity = digest(canonical({
            "snapshot_id": snapshot["id"], "publication_id": evidence["publication_id"],
            "branch": evidence["branch"], "sha": evidence["sha"],
            "checks": stable_checks, "conclusion": evidence["conclusion"],
        }))
        return f"{kind}:{snapshot['id']}:{evidence['publication_id']}:{identity}"

    def selected_candidates(self, cursor=()):
        errors = []
        ids = [candidate for _, candidate, _ in ci_waits._poll_candidates(self.store, True, errors, 1, cursor=cursor)]
        self.assertEqual(errors, [])
        return ids

    def assert_no_author_pending(self):
        self.assertFalse((self.project.root / ci_waits._AUTHOR_PENDING).exists())

    def assert_clean_audit(self):
        self.assertEqual(acceptance.audit(self.project.root), 0)

    def poll_after_author_fault(self, module, attribute, error, *, rows=None):
        snapshot, _ = self.park_with_receipt()
        item = self.block(actor="reviewer")
        with patch.object(module, attribute, side_effect=OSError(error)):
            polled, _ = self.poll(rows)
        return snapshot, item, polled

    def assert_author_wakes_on_ci(self, conclusion, kind):
        snapshot, receipt = self.park_with_receipt()
        # The author registers no wait. Another holder's existing work-item
        # poll is the only source of the terminal observation.
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
        _, idle_reader = self.poll()
        idle_reader.assert_not_called()
        wait = ({"kind": "ci", "publication_id": receipt["publication_id"],
                 "checks": self.wait["checks"]} if conclusion == "success" else self.wait)
        item = self.block(actor="reviewer", wait=wait)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))

        polled, reader = self.poll(self.rows(conclusion))
        self.assertTrue(polled["ok"], polled)
        self.assertEqual(polled["observed"], 1)
        reader.assert_called_once()
        self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
        evidence = self.terminal_payload(item)
        self.assertEqual(evidence["conclusion"], conclusion)
        self.assertEqual(self.author_notices("reviewer"), [])
        self.assert_clean_audit()

        def handle(ctx, *_):
            self.assertEqual(self.author_notices(), [])
            message, = self.project.kernel_queues.read("author_worker", "role:worker", cursor=0)["messages"]
            fact = message["body"]
            self.assertEqual(fact["kind"], kind)
            self.assertEqual(fact["detail"], self.author_fact_detail(kind, snapshot, evidence))
            self.assertEqual(ctx.wait_events, [])
            ctx.handle("finish", {"outcome": "wait", "wait_seconds": 86400,
                "summary": "Handle the CI fact and park again", "state": "Awaiting the next fact"})

        engine = Engine(self.config, driver=ScriptDriver(handle))
        self.assertEqual(engine._dispatch_state(
            self.project, "worker", self.config.roles["worker"],
            event_trigger=True)["_dispatch"].admission, "queue")
        self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
        self.assertEqual(self.author_notices(), [])
        self.assertFalse(should_run(self.project, self.project.snapshots.get(), role_name="worker"))

    def test_uncovered_request_wakes_author_once_without_checks(self):
        snapshot, receipt = self.park_with_receipt()
        pub, sha = receipt["publication_id"], receipt["published_sha"]
        ledger = ci_requests.CiRequests(self.project.root, self.config.ci_requests)
        successful = None
        for workflow, conclusion, kind in (
                ("a", "success", "ci_succeeded"),
                ("b", "failure", "ci_failed"),
                ("c", "cancelled", "ci_failed"),
                ("d", "timed_out", "ci_failed"),
                ("e", "skipped", "ci_failed")):
            identity = ci_requests.request_id(pub, sha, [workflow])
            if conclusion == "success":
                successful = identity
            base = {**ci_binding(identity, pub), "sha": sha, "workflows": [workflow], "attempt": 1, "covered": []}
            ledger.mark_dispatch(identity, dict(base, dispatched_at="2026-10-20T00:00:00+00:00"))
            outcome = dict(base, requested_at="2026-10-20T00:01:00+00:00",
                           runs=[{"workflow": workflow, "run_id": workflow, "head_sha": sha}])
            if workflow == "a":
                # The retained request predates active-hint enrollment.
                with patch.object(ledger, "_enroll"):
                    ledger.record_outcome(identity, outcome)
            else:
                ledger.record_outcome(identity, outcome)
            row = {"run_id": workflow, "sha": sha, "status": "completed", "conclusion": conclusion}
            before = self.author_notices()
            self.poll(reader=Mock(return_value={"checks": [], "runs": [row, {"run_id": workflow}]}))
            self.assertEqual(self.author_notices(), before)
            with patch("mizu.host_drivers.invoke", return_value={"checks": [], "runs": [{"run_id": "other"}, row]}):
                self.clock += 30
                result = ci_waits.poll(self.config, self.project, self.state, now=self.clock, interval=15)
            self.assertTrue(result["ok"], (workflow, conclusion, result))
            self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
            self.assertEqual([fact["kind"] for fact in self.author_notices() if fact not in before], [kind])
            self.poll()[1].assert_not_called()
        batch = next(row for row in ledger.exact_batches(pub, sha) if row["request_id"] == successful)
        ledger.observe(batch, {"runs": [{"run_id": "a", "sha": sha, "status": "completed", "conclusion": "failure"}]})
        sealed = next(row for row in ledger.exact_batches(pub, sha) if row["request_id"] == successful)
        self.assertEqual(sealed["runs"][0]["conclusion"], "success")
        self.assertEqual(list(ledger.active()), [])

    def test_terminal_ci_wakes_unregistered_author_without_acceptance(self):
        for conclusion, kind in (("success", "ci_succeeded"), ("failure", "ci_failed")):
            with self.subTest(conclusion=conclusion):
                self.setUp()  # Each conclusion is an independent offline project.
                self.assert_author_wakes_on_ci(conclusion, kind)

    def test_same_terminal_observation_deduplicates_author_fact_across_waiters(self):
        snapshot, receipt = self.park_with_receipt()
        first = self.block("snapshot", actor="reviewer")
        second = self.block("receipt", actor="reporter", wait={"kind": "ci",
            "publication_id": receipt["publication_id"], "checks": ["lint", "unit"]})

        with patch.object(ci_waits, "observed_now", side_effect=[
                "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:01+00:00"]):
            polled, reader = self.poll()
        self.assertTrue(polled["ok"], polled)
        self.assertEqual(polled["observed"], 2)
        reader.assert_called_once()
        evidence = []
        for item in (first, second):
            result = self.terminal_payload(item)
            self.assertEqual(result["work_item"], item["id"])
            self.assertEqual(result["holder"], item["holder"])
            self.assertEqual(result["publication_id"], receipt["publication_id"])
            self.assertEqual(result["checks"], self.rows())
            self.assertEqual(result["conclusion"], "success")
            self.assertEqual(self.store.get(item["id"]), item)
            evidence.append(result)
        self.assertNotEqual(evidence[0]["observed_at"], evidence[1]["observed_at"])
        self.assertNotEqual(evidence[0]["evidence_digest"], evidence[1]["evidence_digest"])
        fact, = self.author_notices()
        self.assertEqual(fact["kind"], "ci_succeeded")
        self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
        self.assert_clean_audit()
        self.assert_no_author_pending()

        # A genuinely different rerun remains a distinct terminal fact.
        self.block("rerun", actor="reviewer")
        rerun_rows = [{**row, "run": "rerun-" + row["check"]} for row in self.rows()]
        rerun, rerun_reader = self.poll(rerun_rows)
        self.assertTrue(rerun["ok"], rerun)
        self.assertEqual(rerun["observed"], 1)
        rerun_reader.assert_called_once()
        facts = self.author_notices()
        self.assertEqual(len(facts), 2)
        self.assertEqual([fact["kind"] for fact in facts], ["ci_succeeded", "ci_succeeded"])
        self.assertNotEqual(facts[0]["detail"], facts[1]["detail"])
        self.assert_clean_audit()

    def test_timing_enrichment_preserves_evidence_without_duplicate_author_wake(self):
        snapshot, receipt = self.park_with_receipt()
        first_waiter = self.block("before-timing", actor="reviewer")

        observed_at = "2026-12-01T00:30:00+00:00"
        with patch.object(ci_waits, "observed_now", return_value=observed_at):
            first, first_reader = self.poll()
        self.assertTrue(first["ok"], first)
        self.assertEqual(first["observed"], 1)
        first_reader.assert_called_once()
        first_envelope, _ = ci_waits.terminal_evidence(self.store, first_waiter)
        first_result = first_envelope["payload"]
        self.assertEqual(first_result["checks"], self.rows())
        self.assertEqual(first_result["observed_at"], observed_at)
        fact, = self.author_notices()

        second_waiter = self.block("after-timing", actor="reporter", wait={
            "kind": "ci", "publication_id": receipt["publication_id"],
            "checks": ["lint", "unit"],
        })
        timed_rows = [{**row, "started_at": "2026-12-01T00:00:00+00:00",
                       "completed_at": "2026-12-01T00:01:00+00:00"}
                      for row in self.rows()]
        with patch.object(ci_waits, "observed_now", return_value=observed_at):
            enriched, second_reader = self.poll(timed_rows)
        self.assertTrue(enriched["ok"], enriched)
        self.assertEqual(enriched["observed"], 1)
        second_reader.assert_called_once()
        second_envelope, _ = ci_waits.terminal_evidence(self.store, second_waiter)
        second_result = second_envelope["payload"]
        self.assertEqual(second_result["observed_at"], first_result["observed_at"])
        self.assertNotEqual(second_result["evidence_digest"], first_result["evidence_digest"])
        self.assertEqual(len(self.author_notices()), 1)
        self.assertEqual(self.author_notices()[0]["detail"], fact["detail"])
        self.assertEqual(fact["detail"], self.author_fact_detail("ci_succeeded", snapshot, second_envelope["payload"]))
        for check in second_envelope["payload"]["checks"]:
            self.assertEqual(check["started_at"], "2026-12-01T00:00:00+00:00")
            self.assertEqual(check["completed_at"], "2026-12-01T00:01:00+00:00")
            self.assertEqual(check["job_seconds"], 60)
        self.assert_clean_audit()

    def test_descendant_terminal_fact_targets_observed_snapshot_not_wait_pin(self):
        self.park_author()
        item = self.block(actor="reporter")
        (self.project.workspace / "descendant.txt").write_text("descendant")
        observed = self.park_author("reviewer")
        self.external_snapshot_receipt(observed)
        polled, _ = self.poll()
        self.assertEqual(polled["observed"], 1)
        self.assertEqual(self.author_notices(), [])
        fact, = self.author_notices("reviewer")
        evidence = self.terminal_payload(item)
        self.assertEqual(fact["detail"], self.author_fact_detail("ci_succeeded", observed, evidence))

    def test_unbound_and_ambiguous_publication_do_not_wake_author(self):
        snapshot = self.park_author()
        unbound = self.receipt_for()
        item = self.block("unbound", actor="reviewer")
        polled, _ = self.poll()
        self.assertEqual(polled["observed"], 1)
        self.assertEqual(self.terminal_payload(item)["publication_id"], unbound["publication_id"])
        self.assertEqual(self.author_notices(), [])
        bound = self.external_snapshot_receipt(snapshot, sha="e" * 40)
        # A direct receipt wait can still settle, but the competing receipt
        # makes the author projection ambiguous for this digest and branch.
        direct = self.block("ambiguous", actor="reviewer", wait={"kind": "ci",
            "publication_id": bound["publication_id"], "checks": ["lint", "unit"]})
        polled, _ = self.poll(self.rows(sha="e" * 40))
        self.assertEqual(polled["observed"], 1)
        self.assertIsNotNone(ci_waits.terminal_evidence(self.store, direct))
        self.assertEqual(self.author_notices(), [])

    def test_poll_retries_transient_author_binding_failure(self):
        snapshot, _ = self.park_with_receipt()
        item = self.block(actor="reviewer")
        pending = self.project.root / ci_waits._AUTHOR_PENDING

        with patch.object(ci_waits, "_result_author_snapshot", side_effect=OSError("transient read")):
            polled, reader = self.poll()
        reader.assert_called_once()
        self.assertEqual(polled["observed"], 0)
        self.assertEqual(polled["errors"], ["io"])
        self.assertFalse(ci_waits._path(self.store, item).exists())
        self.assertFalse(pending.exists())
        self.assertEqual(self.author_notices(), [])
        self.assertFalse(should_run(self.project, snapshot, role_name="worker"))

        polled, reader = self.poll()
        reader.assert_called_once()
        self.assertTrue(polled["ok"], polled)
        self.assertEqual(polled["observed"], 1)
        evidence = self.terminal_payload(item)
        fact, = self.author_notices()
        self.assertEqual(fact["kind"], "ci_succeeded")
        self.assertEqual(fact["detail"], self.author_fact_detail("ci_succeeded", snapshot, evidence))
        self.assertTrue(should_run(self.project, snapshot, role_name="worker"))
        self.assertFalse(pending.exists())
        self.assert_clean_audit()

    def test_poll_replays_interrupted_author_fact(self):
        for case in ("append", "ambiguous", "clear"):
            if case != "append":
                self.setUp()
            with self.subTest(case=case):
                if case == "append":
                    snapshot, item, polled = self.poll_after_author_fault(
                        author_notices, "_append", "injected queue failure", rows=self.rows("failure"))
                    self.assertEqual(polled["observed"], 1)
                    self.assertEqual(polled["errors"], ["io"])
                    evidence = self.terminal_payload(item)
                    self.assertEqual(evidence["conclusion"], "failure")
                    self.assertFalse(should_run(self.project, snapshot, role_name="worker"))
                    self.assertEqual(self.author_notices(), [])
                    marker = read_json(self.project.root / ci_waits._AUTHOR_PENDING)
                    self.assertEqual(marker["result_digest"], evidence["evidence_digest"])
                    self.store.transition(item["id"], expected_rev=item["rev"], status="open", actor="reviewer",
                                          reason="Plan follow-up after observing failure")
                    self.state = {}  # New producer process; only durable records survive.
                    polled = self.poll_without_observation()
                    self.assertTrue(polled["ok"], polled)
                    row, = self.author_notices()
                    self.assertEqual(row["detail"], self.author_fact_detail("ci_failed", snapshot, evidence))
                    self.assert_no_author_pending()
                    self.poll_without_observation()
                    self.assertEqual(self.author_notices(), [row])
                elif case == "ambiguous":
                    _, _, polled = self.poll_after_author_fault(ci_waits, "_emit_author_fact", "interrupted")
                    self.assertEqual(polled["observed"], 1)
                    self.receipt_for(sha="e" * 40)
                    self.poll_without_observation()
                    self.assertEqual(self.author_notices(), [])
                    self.assert_no_author_pending()
                else:
                    _, _, polled = self.poll_after_author_fault(
                        ci_waits, "_clear_author_pending", "interrupted")
                    self.assertEqual(polled["errors"], ["io"])
                    row, = self.author_notices()
                    self.assertEqual(row["kind"], "ci_succeeded")
                    message, = self.project.kernel_queues.read(
                        "author_worker", "role:worker", unit="author-read")["messages"]
                    self.assertEqual(message["body"], row)
                    self.assertEqual(self.author_notices(), [])
                    polled = self.poll_without_observation()
                    self.assertTrue(polled["ok"], polled)
                    self.assertEqual(self.author_notices(), [])
                    self.assert_no_author_pending()

    def test_partial_workflow_dispatch_retry_preserves_all_publication_ci_checks(self):
        workflows = ["lint", "package", "unit"]
        item = self.block(wait={**self.wait, "checks": workflows})
        receipt = self.receipt_for()
        publication = receipt["publication_id"]
        self.config = dataclasses.replace(self.config, vcs=dict(self.config.vcs))
        context = self.reader(capabilities=("vcs_request",))
        ledger = ci_requests.CiRequests(self.project.root)
        invocations = []

        def provider(settings, request, *, cancel, before_invoke):
            self.assertEqual(request["op"], "request_runs")
            self.assertEqual((request["publication_id"], request["sha"]), (publication, SHA))
            invocations.append([(row["workflow"], row["attempt"]) for row in request["workflows"]])
            before_invoke()
            outcomes = []
            for row in request["workflows"]:
                workflow, attempt = row["workflow"], row["attempt"]
                single = ci_requests.request_id(publication, SHA, [workflow], attempt)
                batch = ci_requests.request_id(publication, SHA, [w["workflow"] for w in request["workflows"]], attempt)
                self.assertEqual(row["request_id"], ci_requests.member_id(single, batch))
                self.assertIsNotNone(ledger.dispatched(row["request_id"]))
                self.assertIsNone(ledger.outcome(row["request_id"]))
                if workflow == "package" and attempt == 1:
                    outcomes.append({**row, "outcome": "not_dispatched", "reason_code": "provider_rejected"})
                else:
                    outcomes.append({**row, "outcome": "run", "run": {
                        "workflow": workflow, "run_id": "run-" + workflow, "head_sha": SHA}})
            return {"publication_id": publication, "sha": SHA, "outcomes": outcomes}

        def request(names, attempt=1):
            return context.handle("vcs_request", {"publication_id": publication,
                                                 "workflows": names, "attempt": attempt})

        def check(workflow, state="success"):
            return {"check": workflow, "sha": SHA, "state": state, "run": "run-" + workflow}

        checks = [check("lint"), check("unit")]
        with patch("mizu.kernel.invoke", side_effect=provider):
            initial = request(workflows)
            self.assertEqual([(row["workflow"], row["outcome"]) for row in initial["outcomes"]],
                             [("lint", "run"), ("package", "not_dispatched"), ("unit", "run")])
            self.assertEqual(initial["outcomes"][1]["reason_code"], "provider_rejected")
            self.assertEqual({tuple(row["workflows"]): row["state"] for row in ledger.page()["items"]},
                             {("lint",): "resolved", ("package",): "not_dispatched", ("unit",): "resolved"})
            self.poll(checks)
            self.assertIsNone(ci_waits.terminal_evidence(self.store, item))
            with self.assertRaisesRegex(Denied, "preceding"):
                request(workflows, attempt=2)
            retry = request(["package"], attempt=2)
            self.assertEqual(retry["runs"][0]["run_id"], "run-package")
            self.assertTrue(request(list(reversed(workflows)))["replayed"])
        self.assertEqual(invocations, [[("lint", 1), ("package", 1), ("unit", 1)], [("package", 2)]])
        self.assertEqual(context.run_evidence()["ci_requests"]["total"], 4)
        self.poll(checks + [check("package", "pending")])
        self.assertIsNone(ci_waits.terminal_evidence(self.store, item))
        self.poll(checks + [check("package")])
        terminal = self.terminal_payload(item)
        self.assertEqual(terminal["publication_id"], publication)
        self.assertEqual(terminal["conclusion"], "success")

    def test_publication_rebinding_preserves_age_without_releasing_pending_or_unknown_waits(self):
        from test_blocked_wait_age import clock
        with clock(0) as start:
            item = self.block()
        with clock(3):
            doing = self.store.transition(item["id"], expected_rev=item["rev"], status="doing", actor="worker")
            child = self.descendant("new publication")
            item = self.store.transition(item["id"], expected_rev=doing["rev"], status="blocked", actor="worker",
                                         wait={**self.wait, "snapshot_id": child["id"]})
        self.assertEqual(item["blocked_since"], start)
        self.assertEqual(item["wait"]["snapshot_id"], child["id"])
        with clock(10**9):
            self.assertEqual(open_pages.page_ready(self.store, role_name="worker")["total"], 0)
            live = open_pages.blocked_liveness(self.store)["items"][0]
            self.assertEqual((live["state"], live["reason"]), ("pending", "terminal_evidence_absent"))
            self.assertEqual(live["blocked_age_seconds"], 10**9)
            self.assertNotIn("outcome", live)  # No receipt/dispatch is not a remote CI failure.
            item = self.store.transition(item["id"], expected_rev=item["rev"], status="blocked", actor="worker",
                                         wait=self.wait, scope="Rebind", reason="Try again")
            self.assertEqual(item["blocked_since"], start)
            with patch("mizu_development.ci_waits.terminal_evidence", side_effect=Denied("corrupt exact receipt")):
                page = open_pages.page_ready(self.store, role_name="worker")
                self.assertEqual((page["total"], page["unknown_blocked"]), (0, 1))
                live = open_pages.blocked_liveness(self.store)["items"][0]
                self.assertEqual((live["state"], live["blocked_age_seconds"]), ("unknown", 10**9))
        self.assertEqual(self.store.get(item["id"]), item)

    def test_registration_refuses_overrides_unpublished_unknown_and_invalid_bindings(self):
        invalid = [dict(self.wait, snapshot_id="f" * 64), dict(self.wait, code_digest="c" * 64),
                   dict(self.wait, branch="published"), dict(self.wait, publication_id=self.publication.id),
                   dict(self.wait, sha=SHA), dict(self.wait, checks=[]),
                   dict(self.wait, checks=["unit", "unit"]), dict(self.wait, checks=["x"] * 65),
                   dict(self.wait, checks=["x" * 257]), dict(self.wait, checks=["bad\nname"]),
                   dict(self.wait, checks=[str(i) + "x" * 100 for i in range(30)])]
        for index, wait in enumerate(invalid):
            with self.subTest(wait=wait), self.assertRaises(Denied):
                self.block(str(index), wait=wait)
        for settings in ({"ci_branch": ""}, {"poll_enabled": False}, {"command": []}):
            with self.subTest(settings=settings), self.assertRaises(Denied):
                with patch.object(self.project.work_items, "vcs", {**self.project.work_items.vcs, **settings}):
                    self.block(str(settings))
        with patch.object(self.project.snapshots, "_history_ids", return_value=[]):
            with self.assertRaisesRegex(Denied, "retained published"):
                self.block("unpublished")
        item = self.block("valid")
        single_check = ci_waits.normalize_publication(
            {**self.wait, "checks": ["unit"]}, snapshots=self.project.snapshots,
            branch="published")
        self.assertEqual(single_check["checks"], ["unit"])
        for key, value in (("code_digest", "c" * 64), ("snapshot_id", "f" * 64)):
            with self.assertRaises(Denied):
                waits.stored(self.store, {**item["wait"], key: value})

    def test_matching_receipt_terminal_result_uses_host_poll_and_explicit_replay_ack(self):
        item = self.block(actor="reviewer")
        self.assertFalse(_role_events_due(self.project, "reviewer"))
        receipt = Publication.record_external(
            self.project.root, branch="published", published_sha=SHA,
            code_digest=self.snapshot["code_digest"], approval="approval", run="external-run",
            projection=public_source_identity(self.snapshot["files"]))
        # The exact publication notice wakes the holder; it is not a CI result,
        # a branch-head fallback or automatic dispatch.
        self.assertTrue(_role_events_due(self.project, "reviewer"))
        with patch("mizu_development.vcs_poll.poll_upstream", return_value=None), \
                patch("mizu_development.vcs_poll.poll_ci", return_value=None), \
                patch("mizu_development.vcs_poll.poll_proposals", return_value=None), \
                patch("mizu.host_drivers.invoke", return_value={"checks": self.rows("failure")}) as adapter:
            events = poll_project_vcs(self.config, self.project, {}, now=1000, interval=15)
        self.assertEqual(events[0]["observed"], 1)
        self.assertEqual(adapter.call_args.args[2], {"op": "status", "branch": "published", "sha": SHA})
        self.assertTrue(_role_events_due(self.project, "reviewer"))
        self.assertEqual(ci_waits.pending(self.store, "searcher"), [])
        context = self.delivery_context("reviewer")
        notice = next(event for event in context.wait_events if event["kind"] == "publication_recorded")
        self.assertEqual({key: notice[key] for key in ("snapshot_id", "code_digest", "publication_id", "sha")},
                         {"snapshot_id": self.snapshot["id"], "code_digest": self.snapshot["code_digest"],
                          "publication_id": receipt["publication_id"], "sha": SHA})
        self.assertNotIn("conclusion", notice)
        event = next(event for event in context.wait_events if event["kind"] == "ci")
        self.assertEqual({key: event[key] for key in ("snapshot_id", "code_digest", "publication_id", "sha")},
                         {"snapshot_id": self.snapshot["id"], "code_digest": self.snapshot["code_digest"],
                          "publication_id": receipt["publication_id"], "sha": SHA})
        self.assertEqual(event["conclusion"], "failure")
        self.assertEqual(event["snapshot_relation"], "exact")
        work_wait_results.complete(context, "ci", {"outcome": "wait", "summary": "Not handled"})
        self.assertEqual(self.delivery_context("reviewer").wait_events, context.wait_events)
        self.acknowledge_delivery(context)
        self.assertEqual(ci_waits.pending(self.store, "reviewer"), [])
        self.assertFalse(_role_events_due(self.project, "reviewer"))
        self.assertEqual(open_pages.page_ready(self.store, role_name="reviewer")["items"][0]["wait_liveness"]["outcome"], "failure")
        result = self.poll_without_observation()
        self.assertEqual(self.store.get(item["id"]), item)  # ack never transitions

    def test_superseded_publication_deliveries_release_after_settlement(self):
        item = self.block(actor="reviewer")
        receipt = self.receipt_for()
        self.poll()
        context = self.delivery_context("reviewer")
        entries = context.wait_manifests["ci"]
        self.assertEqual(len(entries), 2)  # publication notice and terminal CI
        paths = [path for entry in entries for path in self.delivery_paths(entry)]
        delivery_settlement.register(context)
        self.store.transition(item["id"], expected_rev=item["rev"], status="open", actor="reviewer",
                              reason="receipt_route_terminal: handle result")
        delivery_settlement.begin(context, {"ack_events": [e.ack_token for e in entries]})
        self.acknowledge_delivery(context)
        self.assertTrue(all(path.is_file() for path in paths))
        delivery_settlement.succeeded(context, "ci")
        delivery_settlement.finalized(context)
        context.closed = True
        delivery_settlement.closed(context)
        self.assertFalse(any(path.exists() for path in paths))
        self.assertEqual(self.terminal_payload(item)["publication_id"], receipt["publication_id"])

    def test_configured_receipt_budgets_never_resolve_an_incomplete_scan(self):
        item = self.block()
        self.receipt_for()
        wait = item["wait"]
        # A narrow name or record budget does not weaken keyed resolution.
        for narrow in (EvidenceBounds(name_processing_limit=1), EvidenceBounds(record_limit=1)):
            with self.subTest(policy=narrow):
                store = Project(dataclasses.replace(self.config, publication_evidence=narrow), "sample").work_items
                self.assertEqual(store.publication_evidence, narrow)
                self.assertEqual(ci_waits._resolved(store, wait)["sha"], SHA)
        policy = EvidenceBounds(name_processing_limit=10001, record_limit=1001)
        store = Project(dataclasses.replace(self.config, publication_evidence=policy), "sample").work_items
        with patch.object(Publication, "receipt_for_key", wraps=Publication.receipt_for_key) as lookup:
            self.assertEqual(ci_waits._resolved(store, wait)["sha"], SHA)
        lookup.assert_called_once_with(store.root, "published", self.snapshot["code_digest"], policy=policy)
        # Standalone construction retains safe, independent defaults.
        from mizu_development.work_queue_store import QueueWorkStore
        standalone = QueueWorkStore(self.project)
        self.assertEqual(standalone.publication_evidence, EvidenceBounds())
        self.assertEqual(ci_waits._resolved(standalone, wait)["sha"], SHA)

    def test_mismatched_receipts_unknown_or_ambiguous_scans_never_query_status(self):
        self.block()
        self.receipt_for(code_digest="e" * 64)
        self.receipt_for(branch="other")
        result = self.poll_without_observation()
        self.receipt_for()
        # Truncated and stopped scans cannot prove uniqueness. That refusal is
        # now decided inside the keyed lookup (tested in test_receipt_key_lookup);
        # here an unresolved key must still keep the wait pending.
        for reason in ("truncated", "scan_stopped"):
            with self.subTest(reason=reason), patch.object(Publication, "receipt_for_key", return_value=None):
                self.poll_without_observation()
        # One corrupt candidate can conceal a second match; ordinary listings
        # still skip it, but this strict uniqueness consumer stays pending.
        path = self.project.root / "evidence" / "publications" / ("f" * 64 + ".external.json")
        path.write_bytes(b"[]")
        self.assertEqual(Publication.list_receipts(self.project.root)["total"], 4)
        result, reader = self.poll()
        self.assertFalse(result["ok"])
        self.assertEqual(result["observed"], 0)
        reader.assert_not_called()
        path.unlink()
        self.receipt_for(source="e" * 40, sha="e" * 40)
        result = self.poll_without_observation()
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])

    def test_unknown_status_is_pending_even_when_required_rows_appear_green(self):
        item = self.block()
        self.receipt_for()
        invalid_rows = [[], self.rows()[:1], self.rows() + self.rows()[:1],
                        self.rows(sha="e" * 40), self.rows("running"),
                        [{**row, "check": row["check"].upper()} for row in self.rows()],
                        [{**row, "state": None} for row in self.rows()]]
        for rows in invalid_rows:
            with self.subTest(rows=rows):
                result, _ = self.poll(rows=rows)
                self.assertEqual(result["observed"], 0)
        # Exercise the actual host adapter projection, not just an injected reader.
        for metadata in ({"branch": "other"}, {"sha": "e" * 40}, {"complete": False},
                         {"truncated": True}, {"scan_stopped": True}, {"cursor": "more"},
                         {"complete": None}, {"truncated": "false"}):
            with self.subTest(metadata=metadata), patch("mizu.host_drivers.invoke", return_value={
                    "checks": self.rows(), **metadata}):
                self.clock += 30
                result = ci_waits.poll(self.config, self.project, self.state, now=self.clock, interval=15)
                self.assertEqual(result["observed"], 0)
        result, _ = self.poll(reader=Mock(return_value=None))
        self.assertEqual(result["observed"], 0)
        self.assertFalse([event for event in ci_waits.pending(self.store, "worker") if event['kind'] == 'ci'])
        self.assertEqual(self.store.get(item["id"]), item)
        result, _ = self.poll()
        self.assertEqual(result["observed"], 1)
        terminal = next(event for event in ci_waits.pending(self.store, "worker") if event["kind"] == "ci")
        self.assertEqual(terminal["conclusion"], "success")

    def test_frozen_ack_survives_receipt_ambiguity_and_waiter_move(self):
        item = self.block()
        self.receipt_for()
        self.poll()
        context = self.delivery_context()
        # Later ambiguity refuses delivery and acknowledgement rather than
        # trusting the previously stored terminal payload in isolation.
        self.assertEqual(open_pages.page_ready(self.store, role_name="worker")["total"], 1)
        self.receipt_for(source="e" * 40)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])
        self.assertEqual(open_pages.page_ready(self.store, role_name="worker")["unknown_blocked"], 1)
        self.acknowledge_delivery(context)
        shared = ci_waits.shared_store(self.store)
        for entry in context.wait_manifests["ci"]:
            self.assertTrue(shared.received("worker", entry.record_id, entry.record_digest))
        opened = self.store.transition(item["id"], expected_rev=2, status="open", actor="worker")
        self.acknowledge_delivery(context)  # exact retained token is idempotent after the move
        self.assertEqual(self.store.get(item["id"]), opened)

    def test_receipt_ambiguity_during_status_read_cannot_publish_result(self):
        item = self.block()
        self.receipt_for()
        def reader(*_):
            self.receipt_for(source="e" * 40)
            return {"checks": self.rows()}
        result, _ = self.poll(reader=reader)
        self.assertEqual(result["observed"], 0)
        self.assert_no_terminal_evidence(item)
        self.assertEqual(ci_waits.pending(self.store, "worker"), [])

    def test_unknown_publication_does_not_hide_existing_receipt_pinned_ci_result(self):
        self.block()
        old = self.block("receipt-pinned", wait={"kind": "ci", "publication_id": self.publication.id,
                                                "checks": ["unit", "lint"]})
        self.receipt_for()
        path = self.project.root / "evidence" / "publications" / ("f" * 64 + ".external.json")
        path.write_bytes(b"[]")
        result, reader = self.poll()
        self.assertEqual(result["observed"], 1)
        self.assertFalse(result["ok"])
        reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        self.assertEqual([event["work_item"] for event in ci_waits.pending(self.store, "worker")], [old["id"]])

    def publish_descendant(self, snapshot, sha=SHA, **kwargs):
        return self.receipt_for(code_digest=snapshot['code_digest'], sha=sha, **kwargs)

    def poll_until_observed(self, reader=None, *, ticks=8):
        for _ in range(ticks):
            result, adapter = self.poll(reader=reader)
            self.assertLessEqual(adapter.call_count if isinstance(adapter, Mock) else 0,
                                 self.config.vcs['poll_max_ci_wait_targets'])
            if result['observed']:
                return result
        self.fail('No terminal candidate observed within bounded rotation')

    def test_descendant_evidence_is_frozen_and_completion_binds_in_one_call(self):
        item = self.block()
        child = self.descendant('verified child', verified=True)
        receipt = self.publish_descendant(child)
        self.poll_until_observed()
        context = self.delivery_context()
        event = context.wait_events[0]
        self.assertEqual(event['observed_snapshot'], {'snapshot_id': child['id'], 'code_digest': child['code_digest']})
        self.assertEqual(event['snapshot_relation'], 'strict_descendant')
        self.assertEqual(event['snapshot_id'], item['wait']['snapshot_id'])
        self.assertEqual(event['code_digest'], item['wait']['code_digest'])
        self.assertEqual(event['publication_id'], receipt['publication_id'])
        self.assertEqual(event['conclusion'], 'success')
        # A later completed publication cannot redirect source validation/ack.
        later = self.descendant('later')
        self.publish_descendant(later, sha='e' * 40, source='e' * 40)
        with patch.object(self.project.snapshots, '_history_ids', return_value=[later['id']]):
            self.assertEqual(self.delivery_context().wait_events, context.wait_events)
            self.acknowledge_delivery(context)
        self.assertEqual(ci_waits.pending(self.store, 'worker'), [])
        self.assertEqual(open_pages.page_ready(self.store, role_name='worker')['items'][0]['wait_liveness']['outcome'], 'success')
        self.assertEqual(self.store.get(item['id']), item)
        # A later transition retries a missed retirement from the exact history.
        with patch.object(wait_delivery, 'retire', side_effect=OSError('storage unavailable')):
            opened = self.store.transition(item['id'], expected_rev=item['rev'], status='open', actor='worker',
                                           reason='receipt_route_terminal: validate delivery before closing')
        entry, = context.wait_manifests['ci']
        paths = self.delivery_paths(entry)
        self.assertTrue(all(path.exists() for path in paths))
        doing = self.store.transition(item['id'], expected_rev=opened['rev'], status='doing', actor='worker')
        done = self.store.transition(item['id'], expected_rev=doing['rev'], status='done', actor='worker',
                                     snapshot_id=child['id'])
        self.assertEqual(done['status'], 'done')
        self.assertEqual(done['rev'], doing['rev'] + 2)
        self.assertEqual(done['scope'], doing['scope'])
        self.assertEqual(done['delivery']['snapshot_id'], child['id'])
        self.assertEqual(done['delivery']['binding_rev'], doing['rev'] + 1)
        self.assertFalse(any(path.exists() for path in paths))

    def test_disabled_descendants_preserve_exact_resolution_and_evidence_shape(self):
        item = self.block()
        child = self.descendant('child')
        self.publish_descendant(child)
        self.config = dataclasses.replace(self.config, vcs={**self.config.vcs, 'ci_wait_descendants': False})
        result, adapter = self.poll()
        self.assertEqual(result['observed'], 0)
        adapter.assert_not_called()
        self.receipt_for()
        self.poll_until_observed()
        event = next(event for event in self.delivery_context().wait_events if event["kind"] == "ci")
        self.assertNotIn('observed_snapshot', event)
        self.assertEqual(event['snapshot_relation'], 'exact')
        self.assertEqual(event['snapshot_id'], item['wait']['snapshot_id'])
        self.assertEqual(set(ci_waits._read(self.store, item)), {
            'kind', 'trust', 'work_item', 'rev', 'holder', 'publication_id', 'branch', 'sha',
            'snapshot_id', 'code_digest', 'snapshot_relation', 'wait_digest', 'checks',
            'conclusion', 'observed_at'})

    def test_poll_shares_publication_resolution_only_within_one_tick(self):
        items = [self.block(str(index)) for index in range(3)]
        children = [self.descendant("shared") for _ in range(2)]
        future = self.descendant("new receipt next tick")
        self.assertEqual(children[0]["code_digest"], children[1]["code_digest"])
        self.publish_descendant(children[0])
        new_sha = "e" * 40
        snapshots = self.store.snapshots
        expected_lists = {(self.snapshot["code_digest"], "published"): 1, (children[0]["code_digest"], "published"): 1}

        for tick in range(2):
            if tick:
                receipt = self.publish_descendant(future, sha=new_sha)
                expected_lists[future["code_digest"], "published"] = 1
            adapter = Mock(side_effect=lambda settings, op, params: {
                "checks": self.rows("pending", sha=params["sha"])})
            with (patch.object(Publication, "receipt_for_key",
                               wraps=Publication.receipt_for_key) as lookups,
                  patch.object(snapshots, "_walk_ancestry", wraps=snapshots._walk_ancestry) as walks):
                result, _ = self.poll(reader=adapter)
            self.assertTrue(result["ok"], result)
            self.assertEqual(result["observed"], 0)
            self.assertEqual(adapter.call_count, 2 if tick else 1)
            self.assertEqual({call.args[2]["sha"] for call in adapter.call_args_list},
                             {SHA, new_sha} if tick else {SHA})
            # All waiters share a single proof per distinct descendant. A
            # late receipt needs only the newly eligible proof.
            self.assertEqual(walks.call_count, 1 if tick else len(children))
            self.assertEqual(dict(Counter((call.args[2], call.args[1])
                                          for call in lookups.call_args_list)), expected_lists)
            self.assertTrue(all(ci_waits.terminal_evidence(self.store, item) is None for item in items))

        # Terminal evidence still uses the late, uncached safety revalidation.
        result, _ = self.poll(reader=Mock(side_effect=lambda settings, op, params: {
            "checks": self.rows("success" if params["sha"] == new_sha else "pending",
                                sha=params["sha"])}))
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["observed"], len(items))
        events, _ = ci_waits.delivery(self.store, "worker")
        self.assertEqual({event["work_item"] for event in events}, {item["id"] for item in items})
        for event in events:
            self.assertEqual(event["publication_id"], receipt["publication_id"])
            self.assertEqual(event["observed_snapshot"], {
                "snapshot_id": future["id"], "code_digest": future["code_digest"]})
            self.assertEqual(event["snapshot_relation"], "strict_descendant")
            self.assertEqual(event["conclusion"], "success")

    def test_terminal_evidence_survives_pinned_manifest_reclamation(self):
        # A recorded terminal result is stronger than a reclaimed pinned
        # manifest: the wait is satisfied, not impossible.
        for descendant in (False, True):
            if descendant:
                self.setUp()
            with self.subTest(descendant=descendant):
                item = self.block()
                if descendant:
                    self.descendant('intermediate one')
                    self.descendant('intermediate two')
                    child = self.descendant('verified descendant', verified=True)
                    receipt = self.publish_descendant(child)
                else:
                    self.receipt_for()
                self.poll_until_observed()
                current = self.store.get(item['id'])
                before = self.terminal_payload(current)
                if descendant:
                    self.assertEqual(before['ancestry_distance'], 3)
                    self.assertEqual(before['snapshot_relation'], 'strict_descendant')
                    self.assertEqual(before['publication_id'], receipt['publication_id'])
                    self.assertEqual(before['observed_snapshot'], {
                        'snapshot_id': child['id'], 'code_digest': child['code_digest']})
                expected = waits.liveness(self.store, current['wait'], self.project.snapshots.get(), item=current)
                self.assertEqual(expected['state'], 'terminal')
                self.descendant('advance history' if descendant else 'move head')
                pinned = self.snapshot
                (self.project.snapshots.root / 'snapshots' / (pinned['id'] + '.json')).unlink()
                if descendant:
                    after = self.terminal_payload(current)
                    self.assertEqual(after, before)
                live = waits.liveness(self.store, current['wait'], self.project.snapshots.get(), item=current)
                self.assertEqual(without_blocked_age(live), without_blocked_age(expected))

    def test_descendant_terminal_proof_tampering_fails_closed_after_pin_reclamation(self):
        item = self.block()
        self.descendant('intermediate one')
        self.descendant('intermediate two')
        child = self.descendant('verified descendant', verified=True)
        self.publish_descendant(child)
        self.poll_until_observed()
        current = self.store.get(item['id'])
        path = ci_waits._path(self.store, current)
        original = ci_waits._read(self.store, current)
        pinned = self.snapshot
        (self.project.snapshots.root / 'snapshots' / (pinned['id'] + '.json')).unlink()

        for mutation in ('missing', 'wrong-distance'):
            record = dict(original)
            if mutation == 'missing':
                record.pop('ancestry_distance')
            else:
                record['ancestry_distance'] = 2
            write_json(path, record)
            with self.subTest(mutation=mutation), self.assertRaises(Denied):
                self.terminal_payload(current)
            live = waits.liveness(self.store, current['wait'], self.project.snapshots.get(), item=current)
            self.assertEqual((live['state'], live['reason']), ('unknown', 'unreadable'))
            self.assertNotIn('outcome', live)
            self.assertNotIn('evidence', live)
            write_json(path, original)

    def test_pinned_manifest_loss_is_never_claimed_absent_unless_proven(self):
        for case in ('unlinked', 'unreadable', 'read-failure', 'receipt-wait'):
            if case != 'unlinked':
                self.setUp()
            with self.subTest(case=case):
                pinned = self.snapshot
                self.descendant('move head')  # The pinned manifest is no longer current.
                snapshots = self.project.snapshots
                path = snapshots.root / 'snapshots' / (pinned['id'] + '.json')
                wait = ({'kind': 'ci', 'publication_id': self.publication.id,
                         'checks': ['unit', 'lint']}
                        if case == 'receipt-wait' else {**self.wait, 'snapshot_id': pinned['id']})
                item = self.block(wait=wait)
                current = self.store.get(item['id'])

                def live():
                    current = self.store.get(item['id'])
                    return waits.liveness(self.store, current['wait'], snapshots.get(), item=current)

                if case == 'unlinked':
                    # A retained pinned manifest keeps the existing pending outcome.
                    self.assertEqual((live()['state'], live()['reason']), ('pending', 'terminal_evidence_absent'))
                    path.unlink()
                    state = live()
                    self.assertEqual((state['state'], state['reason']), ('impossible', 'pinned_snapshot_not_retained'))
                    # Proven absence is a readiness wake, not another 15-day block.
                    ready = open_pages.page_ready(self.store, role_name='worker')
                    self.assertIn(item['id'], [row['id'] for row in ready['items']])
                elif case == 'unreadable':
                    path.write_bytes(b'not a manifest')
                    state = live()
                    self.assertNotEqual(state['reason'], 'pinned_snapshot_not_retained')
                elif case == 'read-failure':
                    path.unlink()
                    with patch('mizu_development.ci_waits.terminal_evidence', side_effect=OSError('read refused')):
                        state = live()
                    self.assertEqual((state['state'], state['reason']), ('unknown', 'unreadable'))
                    self.assertNotIn('outcome', state)
                    self.assertNotIn('evidence', state)
                else:
                    path.unlink()
                    state = waits.liveness(self.store, current['wait'], snapshots.get(), item=current)
                    self.assertNotEqual(state['reason'], 'pinned_snapshot_not_retained')

    def test_publication_ci_wait_reaches_descendant_beyond_history_index(self):
        # The operator's fixed check: 100 snapshots after pinning, history_index=8.
        item, snapshots = self.block_with_snapshots()
        with patch.object(snapshots, 'history_index', 8):
            chain = [self.descendant(f'deep-{i}') for i in range(100)]
            receipt = self.publish_descendant(chain[-1])
            self.assertNotIn(self.snapshot['id'], self.snapshot_history_ids(snapshots))
            result = self.poll_until_observed(ticks=12)
            self.assertTrue(result['observed'] >= 1)
            event = next(event for event in self.delivery_context().wait_events if event['kind'] == 'ci')
            self.assertEqual(event['snapshot_relation'], 'strict_descendant')
            self.assertEqual(event['observed_snapshot'],
                             {'snapshot_id': chain[-1]['id'],
                              'code_digest': chain[-1]['code_digest']})
            self.assertEqual(event['publication_id'], receipt['publication_id'])

    def external_snapshot_receipt(self, snapshot, sha=SHA):
        return Publication.record_external(
            self.project.root, branch="published", published_sha=sha, approval="operator",
            code_digest=snapshot["code_digest"], snapshot_id=snapshot["id"],
            projection=public_source_identity(snapshot["files"]), snapshots=self.project.snapshots)

    def test_short_lift_tables_resume_exact_receipt_after_gc(self):
        item, snapshots = self.block_with_snapshots()
        with patch.object(snapshots, 'history_index', 1):
            for i in range(8):
                target = self.descendant(f'short-{i}')
        receipt = self.external_snapshot_receipt(target)
        # Eight fits in four bits, but these tables can only walk parents.
        with patch.object(snapshots, 'history_index', 4):
            gc = self.collect_snapshots()
            for walked in range(1, 5):
                self.poll_without_observation()
                checkpoint, = (self.store.root / 'ci-wait-proofs').glob('*.json')
                self.assertEqual(read_json(checkpoint)['walked'], walked)
            result, reader = self.poll()
            reader.assert_called_once()
            self.assertEqual(result['observed'], 1, result)
            event = self.terminal_payload(item)
            self.assertEqual(event['ancestry_distance'], 8)
            self.assertEqual(event['publication_id'], receipt['publication_id'])

    def test_four_edge_exact_receipt_resumes_after_gc_and_restart(self):
        self.reopen(history_index=2)
        item = self.block()
        # A retained four-edge jump must not consume the entire proof after shrinking the window.
        with patch.object(self.project.snapshots, 'history_index', 3):
            _, frontier, _, target = [self.descendant(f"proof-{i}") for i in range(4)]
        for i in range(5):
            self.descendant(f"evict-{i}")
        self.assertNotIn(target["id"], self.snapshot_history_ids())
        receipt = self.external_snapshot_receipt(target)

        result, reader = self.poll()
        self.assertEqual(result["observed"], 0, result)
        reader.assert_not_called()
        self.assertIsNone(ci_waits.terminal_evidence(self.store, item))
        checkpoint, = (self.store.root / "ci-wait-proofs").glob("*.json")
        proof = read_json(checkpoint)
        self.assertEqual((proof["source"], proof["frontier"], proof["walked"], proof["remaining"]),
                         (target["id"], frontier["id"], 2, 2))

        gc = self.collect_snapshots()
        self.assertGreater(gc["snapshots"], 0)
        self.reopen(state=True)

        result, reader = self.poll()
        reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        self.assertEqual(result["observed"], 1, result)
        self.assertFalse(checkpoint.exists())
        event = self.terminal_payload(item)
        self.assertEqual(event["conclusion"], "success")
        self.assertEqual(event["ancestry_distance"], 4)
        self.assertEqual(event["observed_snapshot"],
                         {"snapshot_id": target["id"], "code_digest": target["code_digest"]})
        self.assertEqual(event["publication_id"], receipt["publication_id"])

    def test_late_exact_receipt_outside_history_survives_gc_and_restart(self):
        self.reopen(history_index=8)
        item = self.block()
        chain = [self.descendant(f"exact-{i}") for i in range(65)]
        target = chain[44]  # distance 45: the proof opens a lift 13 parents back
        self.assertNotIn(target["id"], self.snapshot_history_ids())
        self.poll()[1].assert_not_called()
        receipt = self.external_snapshot_receipt(target)
        strict = lambda sid: self.project.snapshots.require_descendant_proof(self.snapshot["id"], sid)[1]
        self.assertIn((target["id"], target["id"]), list(
            ci_waits._candidates(self.store, item, True, wait_distance=strict)))

        # A later same-branch receipt cannot retire this wait's discoverable
        # receipt. It is neither the newest receipt nor a rolling digest root.
        self.receipt_for(code_digest="0" * 64, sha="f" * 40)
        self.assertEqual(Publication.read_receipt(self.project.root, receipt["publication_id"]), receipt)
        pending = Mock(return_value={"checks": self.rows("pending")})
        self.assertEqual(self.poll(reader=pending)[0]["observed"], 0)
        pending.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        self.assert_no_terminal_evidence(item)

        result = self.collect_snapshots()
        self.assertGreater(result["snapshots"], 0)
        for retained in (self.snapshot, target, chain[31]):
            self.assertEqual(self.project.snapshots.binding(retained["id"])["id"], retained["id"])

        self.reopen(state=True)
        with patch("mizu_development.publication.os.listdir", side_effect=AssertionError("receipt directory scan")):
            self.poll_until_observed()
        event = next(event for event in self.delivery_context().wait_events if event["kind"] == "ci")
        self.assertEqual(event["observed_snapshot"],
                         {"snapshot_id": target["id"], "code_digest": target["code_digest"]})
        self.assertEqual(event["publication_id"], receipt["publication_id"])
        self.assertEqual(self.terminal_payload(item)["ancestry_distance"], 45)

    def test_exact_receipt_at_255_and_256_resumes_across_gc_and_restart(self):
        from mizu_development import ci_ancestry
        from mizu.fs import write_json as write_local
        self.reopen(history_index=8)

        def reopen():
            self.reopen(state=True)

        reopen()

        def block_at(key, record):
            return self.block(key, wait={**self.wait, 'snapshot_id': record['id']})

        unrelated = self.descendant('sibling', publish=False)
        with patch.object(self.project.snapshots, '_history_ids', return_value=[unrelated['id']]):
            sibling = block_at('sibling', unrelated)
        first = self.descendant('first')
        long = block_at('distance-256', first)
        second = self.descendant('second')
        short = block_at('distance-255', second)
        chain = [self.descendant(f'boundary-{i}') for i in range(255)]
        target = chain[-1]
        for i in range(9):
            self.descendant(f'evict-{i}')
        snapshots = self.project.snapshots
        self.assertNotIn(target['id'], self.snapshot_history_ids(snapshots))
        receipt = self.external_snapshot_receipt(target)
        receipt_id = receipt['publication_id']
        self.receipt_for(code_digest='0' * 64, sha='f' * 40)  # exact receipt is not newest
        paths = ci_ancestry.PollProofs(self.store)
        long_path, sibling_path = (paths._path(item, receipt_id) for item in (long, sibling))

        result, reader = self.poll()
        reader.assert_called_once()
        self.assertEqual(result['observed'], 1, result)
        self.assertEqual(self.terminal_payload(short)['ancestry_distance'], 255)
        self.assert_no_terminal_evidence(long)
        checkpoint = read_json(long_path)
        frontier = chain[126]
        self.assertEqual(checkpoint['frontier'], frontier['id'])
        self.assertEqual(checkpoint['walked'], 128)
        self.assertEqual(checkpoint['remaining'], 128)
        self.assertNotEqual(read_json(sibling_path)['binding'], checkpoint['binding'])

        gc = self.collect_snapshots()
        self.assertGreater(gc['snapshots'], 0)
        for record in (first, second, target, frontier):
            self.assertEqual(snapshots.get(record['id']), record)

        # A missing, corrupt or differently-bound checkpoint cannot shortcut
        # discovery, even if its claimed distance is correct.
        for mutation in ('missing', 'checksum', 'other-wait'):
            if mutation == 'missing':
                long_path.unlink()
            elif mutation == 'checksum':
                write_local(long_path, {**checkpoint, 'walked': 129})
            else:
                write_local(long_path, read_json(sibling_path))
            reopen()
            with self.subTest(mutation=mutation):
                self.poll()[1].assert_not_called()
                self.assertEqual(read_json(long_path), checkpoint)
                self.assert_no_terminal_evidence(long)
                self.assert_no_terminal_evidence(sibling)

        frontier_path = snapshots.root / 'snapshots' / (frontier['id'] + '.json')
        frontier_path.unlink()
        reopen()
        self.poll()[1].assert_not_called()
        write_local(frontier_path, {**frontier, 'parent': '0' * 64})
        self.poll()[1].assert_not_called()
        write_local(frontier_path, frontier)

        reopen()
        result, reader = self.poll()
        reader.assert_called_once_with(self.config.vcs, 'status', {'branch': 'published', 'sha': SHA})
        self.assertEqual(result['observed'], 1, result)
        self.assertFalse(long_path.exists())
        self.assert_no_terminal_evidence(sibling)
        original = ci_waits._read(self.store, long)
        self.assertEqual(original['ancestry_distance'], 256)
        self.assertEqual(original['ancestry_prefix'], checkpoint)
        self.assertEqual(original['publication_id'], receipt_id)
        gc = self.collect_snapshots()
        reopen()
        snapshots = self.project.snapshots
        with patch.object(snapshots, 'get', wraps=snapshots.get) as reads:
            event = self.terminal_payload(long)
        self.assertLessEqual(reads.call_count, snapshots.history_index + 2)
        self.assertEqual(event['ancestry_distance'], 256)
        self.assertEqual(event['observed_snapshot'], {
            'snapshot_id': target['id'], 'code_digest': target['code_digest']})
        self.assertNotIn('ancestry_prefix', event)
        result_path = ci_waits._path(self.store, long)
        for mutation in ('distance', 'prefix', 'missing-prefix'):
            record = dict(original)
            if mutation == 'distance':
                record['ancestry_distance'] = 255
            elif mutation == 'prefix':
                # Even a checksummed but incorrect frontier is not a lift.
                prefix = {k: v for k, v in checkpoint.items() if k != 'sha256'}
                record['ancestry_prefix'] = ci_ancestry._sealed({**prefix, 'frontier': second['id']})
            else:
                record.pop('ancestry_prefix')
            write_local(result_path, record)
            with self.subTest(mutation=mutation), self.assertRaises(Denied):
                self.terminal_payload(long)
        write_local(result_path, original)
        self.assertEqual(self.terminal_payload(long), event)
        delivery = self.delivery_context()
        selected = [row for row in delivery.wait_events if row['work_item'] == long['id']]
        self.assertEqual([row['evidence_digest'] for row in selected], [event['evidence_digest']])
        self.acknowledge_delivery(delivery, selected)
        self.assertFalse(any(row['work_item'] == long['id'] for row in self.delivery_context().wait_events))
        self.store.transition(sibling['id'], expected_rev=sibling['rev'], status='open',
                              actor='worker', reason='Cancel sibling wait')
        self.poll()[1].assert_not_called()
        self.assertFalse(sibling_path.exists())

    def test_long_proof_keeps_advancing_on_quiet_change_stream(self):
        from mizu_development import ci_ancestry

        self.reopen(history_index=8, change_stream=True)
        item = self.block()
        for i in range(385):
            target = self.descendant(f'long-{i}')
        for i in range(9):
            self.descendant(f'advance-{i}')
        receipt = self.external_snapshot_receipt(target)
        path = ci_ancestry.PollProofs(self.store)._path(item, receipt['publication_id'])

        for expected in (128, 256, None):
            self.clock += 30
            reader = Mock(return_value={'checks': self.rows()})
            result = ci_waits.poll(self.config, self.project, self.state, now=self.clock,
                                   interval=15, reader=reader, changes_reader=Mock(
                                       return_value={'subjects': [], 'next_cursor': 'quiet'}))
            self.assertTrue(result['ok'], result)
            if expected is not None:
                reader.assert_not_called()
                self.assertIsNone(self.state['ci_wait_invalidation'])
                self.assertEqual(read_json(path)['walked'], expected)
            else:
                reader.assert_called_once()
                self.assertEqual(result['observed'], 1)
        self.assertFalse(path.exists())
        with patch.object(self.project.snapshots, 'get', wraps=self.project.snapshots.get) as reads:
            self.assertEqual(self.terminal_payload(item)['ancestry_distance'], 385)
        self.assertLessEqual(reads.call_count, self.project.snapshots.history_index + 2)

    def test_snapshot_receipt_does_not_select_a_same_digest_impostor_or_ambiguous_key(self):
        parent = self.descendant("wait parent")
        item = self.block(wait={**self.wait, "snapshot_id": parent["id"]})
        sibling = self.descendant("same capture", parent=self.snapshot["id"], publish=False)
        actual = self.descendant("same capture")
        self.assertEqual(sibling["code_digest"], actual["code_digest"])
        self.external_snapshot_receipt(sibling)
        # The pinned wait cannot observe the sibling; the rolling descendant
        # cannot borrow the sibling's publication just because content matches.
        self.poll()[1].assert_not_called()
        receipt = self.external_snapshot_receipt(actual, sha="e" * 40)
        self.poll()[1].assert_not_called()
        keys = Publication.key_observation(self.store.root, policy=self.store.publication_evidence)
        self.assertEqual(list(keys.snapshot_receipts("published", self.project.snapshots, strict=True)), [])
        self.assert_no_terminal_evidence(item)
        self.assertEqual(Publication.read_receipt(self.project.root, receipt["publication_id"]), receipt)
        # No CI authority does not mean no GC reference: the sibling was not
        # published into history and only its retained receipt keeps it live.
        report = self.collect_snapshots()
        self.assertEqual(self.project.snapshots.binding(sibling["id"])["id"], sibling["id"])

    def test_corrupt_out_of_window_snapshot_receipt_cannot_authorize_poll_or_gc(self):
        item = self.block()
        target = self.descendant("corruptible", publish=False)
        receipt = self.external_snapshot_receipt(target)
        path = self.project.root / "evidence" / "publications" / (receipt["publication_id"] + ".external.json")
        path.write_bytes(b"{}")
        result, adapter = self.poll()
        adapter.assert_not_called()
        self.assertFalse(result["ok"], result)
        self.assert_no_terminal_evidence(item)
        distance = lambda sid: self.project.snapshots.require_descendant_proof(self.snapshot["id"], sid)[1]
        with self.assertRaises(Denied):
            list(ci_waits._candidates(self.store, item, True, wait_distance=distance))
        report = _automatic_snapshot_gc(self.project, 2_000_000_000)
        self.assertNotEqual(report["status"], "collected", report)
        self.assertEqual(self.project.snapshots.binding(target["id"])["id"], target["id"])

    def test_descendant_ancestry_is_strict_complete_and_lift_bounded(self):
        item, snapshots = self.block_with_snapshots()
        with patch.object(snapshots, 'history_index', 2):
            one, two, three, four = [self.descendant(label) for label in ('one', 'two', 'three', 'four')]
            for snap in (one, two, three, four):
                self.publish_descendant(snap, source=snap['id'][:40])
            for snap in (two, three):
                resolved = ci_waits._candidate_wait(self.store, item['wait'], snap['id'])
                self.assertEqual(resolved['observed_snapshot']['snapshot_id'], snap['id'])
            with self.assertRaisesRegex(Denied, 'Ancestry fact incomplete within history budget'):
                ci_waits._candidate_wait(self.store, item['wait'], four['id'])
            with self.assertRaises(Denied):
                ci_waits._candidate_wait(self.store, item['wait'], self.snapshot['id'])
            with patch.object(snapshots, '_history_at', return_value=[four['id']]):
                result, adapter = self.poll()
                self.assertEqual(result['observed'], 0)
                adapter.assert_not_called()
            self.descendant('move rolling history')
            with patch.object(snapshots, '_history_at', return_value=[three['id']]):
                self.poll_until_observed()
            self.assertEqual(self.delivery_context().wait_events[0]['observed_snapshot']['snapshot_id'], three['id'])
        # Three edges must land at two before jumping to the root. Losing that
        # middle manifest is not permission to infer ancestry from history order.
        path = snapshots.root / 'snapshots' / (two['id'] + '.json')
        raw = path.read_bytes()
        path.unlink()
        with self.assertRaisesRegex(Denied, 'not found'):
            ci_waits._candidate_wait(self.store, item['wait'], three['id'])
        path.write_bytes(raw)
        # A sibling cannot prove the edge.
        sibling = self.descendant('sibling', parent=self.snapshot['id'], publish=False)
        child_wait = {**item['wait'], 'snapshot_id': one['id'], 'code_digest': one['code_digest']}
        with self.assertRaisesRegex(Denied, 'not a newer descendant'):
            ci_waits._candidate_wait(self.store, child_wait, sibling['id'])
        with patch.object(self.project.snapshots, '_history_ids', return_value=[
                self.snapshot['id'], sibling['id'], one['id'], two['id']]):
            # Neither retained-looking siblings nor real ancestors displace
            # valid status targets. Order alone grants no ancestry.
            candidates = list(ci_waits._candidates(self.store, {**item, 'wait': child_wait}, True))
            self.assertEqual(candidates, [(one['id'], None), (two['id'], two['id'])])
            self.assertEqual(list(ci_waits._candidates(
                self.store, {**item, 'wait': child_wait}, True, newest_first=True)), candidates)

    def test_repeat_selection_reuses_snapshot_proofs_not_publication_results(self):
        snapshots = self.project.snapshots
        anchor = self.descendant('wait')
        self.block(wait={**self.wait, 'snapshot_id': anchor['id']})
        sibling = self.descendant('sibling', parent=self.snapshot['id'], publish=False)
        self.external_snapshot_receipt(sibling, sha='1' * 40)
        children = [self.descendant(str(i)) for i in range(3)]
        for i, child in enumerate(children):
            self.external_snapshot_receipt(child, sha=str(i + 2) * 40)

        self.assertEqual(self.selected_candidates(), [children[0]['id']])
        with (patch.object(snapshots, 'get', wraps=snapshots.get) as reads,
              patch.object(snapshots, 'binding', wraps=snapshots.binding) as binds,
              patch.object(snapshots, '_walk_ancestry', wraps=snapshots._walk_ancestry) as walks,
              patch.object(snapshots, '_history_at', wraps=snapshots._history_at) as histories):
            self.assertEqual(self.selected_candidates(('published', '2' * 40)), [children[1]['id']])
            # Item loading revalidates the wait pin through binding() (a
            # stat-cached read on POSIX, a full read on Windows); selection
            # itself must not read any manifest again. Every get() of the
            # anchor must therefore be accounted for by a binding() call.
            read_ids = [call.args[0] for call in reads.call_args_list]
            bind_ids = [call.args[0] for call in binds.call_args_list]
            self.assertLessEqual(read_ids.count(anchor['id']), bind_ids.count(anchor['id']))
            self.assertEqual([sid for sid in read_ids if sid != anchor['id']], [])
            walks.assert_not_called()
            histories.assert_not_called()
        newer = self.descendant('new publication')
        self.external_snapshot_receipt(newer, sha='e' * 40)
        with (patch.object(snapshots, 'get', wraps=snapshots.get) as reads,
              patch.object(snapshots, 'binding', wraps=snapshots.binding) as binds,
              patch.object(snapshots, '_walk_ancestry', wraps=snapshots._walk_ancestry) as walks):
            self.assertEqual(self.selected_candidates(('published', '4' * 40)), [newer['id']])
            read_ids = [call.args[0] for call in reads.call_args_list]
            bind_ids = [call.args[0] for call in binds.call_args_list]
            self.assertEqual(read_ids.count(newer['id']), 1)
            self.assertLessEqual(read_ids.count(anchor['id']), bind_ids.count(anchor['id']))
            self.assertEqual([sid for sid in read_ids
                              if sid not in (anchor['id'], newer['id'])], [])
            self.assertEqual(walks.call_count, 1)
        self.external_snapshot_receipt(newer, sha='f' * 40)
        self.assertEqual(self.selected_candidates(('published', '4' * 40)), [children[0]['id']])

    def test_warm_poll_reuses_long_retained_snapshot_line_without_manifest_rereads(self):
        snapshots = self.project.snapshots
        anchor = self.snapshot['id']
        self.block()
        line = [self.descendant(f'warm-{i}') for i in range(40)]
        self.publish_descendant(line[-1])
        pending = Mock(return_value={'checks': self.rows('pending')})

        def counted_poll():
            with (patch.object(snapshots, 'get', wraps=snapshots.get) as reads,
                  patch.object(snapshots, 'binding', wraps=snapshots.binding) as binds):
                result, _ = self.poll(reader=pending)
            read_ids = [call.args[0] for call in reads.call_args_list]
            bind_ids = [call.args[0] for call in binds.call_args_list]
            self.assertLessEqual(read_ids.count(anchor), bind_ids.count(anchor))
            return result, read_ids

        result, _ = self.poll(reader=pending)
        self.assertTrue(result['ok'], result)
        self.assertEqual(result['observed'], 0)

        result, read_ids = counted_poll()
        self.assertTrue(result['ok'], result)
        self.assertEqual(result['observed'], 0)
        self.assertEqual([sid for sid in read_ids if sid != anchor], [])

        newer = self.descendant('warm-new')
        self.publish_descendant(newer)
        result, read_ids = counted_poll()
        self.assertTrue(result['ok'], result)
        self.assertEqual(result['observed'], 0)
        self.assertIn(newer['id'], read_ids)
        self.assertEqual(set(read_ids) - {anchor, newer['id']}, set())

    def test_rolling_snapshot_bindings_survive_history_eviction(self):
        for unbound in (False, True):
            if unbound:
                self.setUp()
            with self.subTest(unbound=unbound):
                snapshots = self.project.snapshots
                with patch.object(snapshots, 'history_index', 3):
                    anchor = self.descendant('wait')
                    self.block(wait={**self.wait, 'snapshot_id': anchor['id']})
                    first = self.descendant('first')
                    self.external_snapshot_receipt(first, sha='2' * 40)
                    self.assertEqual(self.selected_candidates(), [first['id']])
                    if unbound:
                        # Unbound local snapshots enter the rolling window; their proven
                        # bindings must survive the next publication's refresh.
                        local_a = self.descendant('locala')
                        local_b = self.descendant('localb')
                        self.selected_candidates(('published', '2' * 40))
                    else:
                        # The anchor leaves the rolling window; its proven binding must
                        # still serve the next publication without a manifest read.
                        for number in range(3):
                            self.descendant(f'push{number}')
                    second = self.descendant('second')
                    self.external_snapshot_receipt(second, sha='3' * 40)
                    with patch.object(snapshots, 'get', wraps=snapshots.get) as reads, \
                            patch.object(snapshots, 'binding', wraps=snapshots.binding) as binds:
                        self.assertEqual(self.selected_candidates(('published', '2' * 40)), [second['id']])
                        read_ids = [call.args[0] for call in reads.call_args_list]
                        bind_ids = [call.args[0] for call in binds.call_args_list]
                    self.assertIn(second['id'], read_ids)
                    if unbound:
                        self.assertNotIn(local_a['id'], read_ids)
                        self.assertNotIn(local_b['id'], read_ids)
                    else:
                        self.assertLessEqual(read_ids.count(anchor['id']), bind_ids.count(anchor['id']))

    def test_candidate_discovery_reads_linear_manifests_in_any_history_order(self):
        item, snapshots = self.block_with_snapshots()
        children = [self.descendant(str(i))['id'] for i in range(64)]
        retained = self.snapshot_history_ids(snapshots)
        self.assertTrue(set(children).issubset(retained))
        orders = [retained, list(reversed(retained)), retained[::2] + retained[1::2]]
        for history in orders:
            for newest_first in (False, True):
                with self.subTest(history=history[:2], newest_first=newest_first), patch.object(
                        snapshots, '_history_ids', return_value=history), patch.object(
                        snapshots, 'validate_manifest', wraps=snapshots.validate_manifest) as reads:
                    candidates = list(ci_waits._candidates(self.store, item, True, newest_first=newest_first))
                ordered = reversed(history) if newest_first else history
                self.assertEqual(candidates, [(self.snapshot['id'], None)] + [
                    (sid, sid) for sid in ordered if sid in children])
                self.assertEqual(len(candidates), 65)
                self.assertLessEqual(reads.call_count, len(children) + 1)

    def test_candidate_memo_preserves_bounds_branches_duplicates_and_revalidates(self):
        item, snapshots = self.block_with_snapshots()
        # An out-of-budget candidate must not poison still-eligible older ones.
        with patch.object(snapshots, 'history_index', 2):
            one, two, three = [self.descendant(str(i)) for i in range(3)]
            too_far = self.descendant('too far', parent=three['id'], publish=False)
            with patch.object(snapshots, '_history_ids', return_value=[too_far['id'], three['id']]):
                self.assertEqual(list(ci_waits._candidates(self.store, item, True)), [
                    (self.snapshot['id'], None), (three['id'], three['id'])])
        four = self.descendant('four')
        sibling = self.descendant('sibling', parent=self.snapshot['id'], publish=False)
        child_wait = {**item, 'wait': {**item['wait'], 'snapshot_id': one['id'], 'code_digest': one['code_digest']}}
        history = [four['id'], sibling['id'], two['id'], three['id'], two['id'], one['id']]
        path = snapshots.root / 'snapshots' / (two['id'] + '.json')
        raw = path.read_bytes()
        for corrupt in (False, True):
            if corrupt:
                write_json(path, {**two, 'parent': self.snapshot['id']})
            else:
                path.unlink()
            with self.subTest(corrupt=corrupt), patch.object(snapshots, '_history_ids', return_value=history):
                # Both lifts to one bypass two, but two itself is not a candidate.
                self.assertEqual(list(ci_waits._candidates(self.store, child_wait, True)), [
                    (one['id'], None), (four['id'], four['id']), (three['id'], three['id'])])
                # From three, the path to the original wait must land at two.
                # Four's direct jump and the unrelated valid branch still qualify.
                self.assertEqual(list(ci_waits._candidates(self.store, item, True)), [
                    (self.snapshot['id'], None), (four['id'], four['id']),
                    (sibling['id'], sibling['id']), (one['id'], one['id'])])
            path.write_bytes(raw)
            # No cache survives a discovery call; repaired links are read again.
            with patch.object(snapshots, '_history_ids', return_value=history):
                self.assertEqual(list(ci_waits._candidates(self.store, child_wait, True)), [
                    (one['id'], None), (four['id'], four['id']),
                    (two['id'], two['id']), (three['id'], three['id'])])

    def test_newer_pending_candidate_does_not_starve_older_red_candidate(self):
        item = self.block()
        older = self.descendant('older')
        newer = self.descendant('newer')
        self.publish_descendant(older)
        self.publish_descendant(newer, sha='e' * 40, source='e' * 40)
        self.config = dataclasses.replace(self.config, vcs={**self.config.vcs, 'poll_max_ci_wait_targets': 1})
        self.state['ci_wait_cursor'] = ["published", SHA]
        seen = []
        def reader(settings, op, params):
            seen.append(params)
            return {'checks': self.rows('failure') if params['sha'] == SHA else []}
        result, _ = self.poll(reader=reader)
        self.assertEqual(result['observed'], 0)
        self.assertEqual(seen, [{'branch': 'published', 'sha': 'e' * 40}])
        self.poll_until_observed(reader)
        event = self.delivery_context().wait_events[0]
        self.assertEqual(event['observed_snapshot']['snapshot_id'], older['id'])
        self.assertEqual(event['conclusion'], 'failure')
        self.assertEqual(self.store.get(item['id']), item)
        self.assertTrue(all(p['branch'] == 'published' for p in seen))

    def test_ambiguous_descendant_is_isolated_and_status_still_requires_exact_complete_coverage(self):
        item = self.block()
        ambiguous = self.descendant('ambiguous')
        self.publish_descendant(ambiguous, sha='a' * 40)
        self.publish_descendant(ambiguous, sha='e' * 40, source='e' * 40)
        healthy = self.descendant('healthy')
        self.publish_descendant(healthy, branch='other', sha='f' * 40, source='f' * 40)
        # Neither a wrong-branch receipt nor the ambiguous pair can query status.
        for _ in range(2):
            _, adapter = self.poll()
            adapter.assert_not_called()
        receipt = self.publish_descendant(healthy, source='1' * 40)
        self.config = dataclasses.replace(self.config, vcs={**self.config.vcs, 'poll_max_ci_wait_targets': 4})
        bad = [{'checks': self.rows()[:1]}, {'checks': self.rows(sha='e' * 40)},
               {'checks': self.rows(), 'branch': 'other'}, {'checks': self.rows(), 'sha': 'e' * 40},
               {'checks': self.rows(), 'complete': False}, {'checks': self.rows(), 'cursor': 'more'}]
        for response in bad:
            with self.subTest(response=response):
                result, adapter = self.poll(reader=Mock(return_value=response))
                self.assertEqual(result['observed'], 0)
                adapter.assert_called_once_with(self.config.vcs, 'status', {'branch': 'published', 'sha': SHA})
        self.poll_until_observed()
        event = self.delivery_context().wait_events[0]
        self.assertEqual(event['publication_id'], receipt['publication_id'])
        self.assertEqual(event['observed_snapshot']['snapshot_id'], healthy['id'])
        self.assertEqual(event['snapshot_id'], item['wait']['snapshot_id'])

    def test_frozen_descendant_delivery_revalidates_source_but_ack_uses_record(self):
        item = self.block()
        child = self.descendant('child')
        receipt = self.publish_descendant(child)
        self.poll_until_observed()
        context = self.delivery_context()
        original = ci_waits._read(self.store, item)
        path = ci_waits._path(self.store, item)
        for changes in ({'sha': 'e' * 40}, {'publication_id': 'e' * 64},
                        {'snapshot_relation': 'exact'},
                        {'observed_snapshot': {'snapshot_id': child['id'], 'code_digest': 'f' * 64}},
                        {'observed_snapshot': {'snapshot_id': None, 'code_digest': child['code_digest']}}):
            with self.subTest(changes=changes):
                write_json(path, {**original, **changes})
                self.assertEqual(ci_waits.pending(self.store, 'worker'), [])
                fresh = self.delivery_context()
                self.assertEqual(fresh.wait_events, [])
        write_json(path, original)
        manifest = self.project.snapshots.root / 'snapshots' / (child['id'] + '.json')
        raw = manifest.read_bytes()
        write_json(manifest, {**child, 'parent': None})  # invalid immutable identity
        with self.assertRaisesRegex(Denied, 'integrity'):
            self.terminal_payload(item)
        manifest.write_bytes(raw)
        # New ambiguity blocks another source projection, not receipt of the
        # already-delivered immutable event.
        self.publish_descendant(child, source='e' * 40)
        with self.assertRaisesRegex(Denied, 'unique'):
            self.terminal_payload(item)
        self.acknowledge_delivery(context)
        entry, = context.wait_manifests["ci"]
        self.assertTrue(ci_waits.shared_store(self.store).received("worker", entry.record_id, entry.record_digest))
        self.assertEqual(ci_waits._read(self.store, item), original)
        self.assertEqual(original['publication_id'], receipt['publication_id'])

    def test_unique_pair_rotation_covers_targets_despite_duplicate_items_and_candidates(self):
        self.receipt_for()
        # Many items and descendant candidates resolve to the same exact pair.
        # They must not consume the other targets' slots, even after read errors.
        children = [self.descendant(str(i)) for i in range(6)]
        shas = [SHA] * 4 + ['1' * 40, '2' * 40]
        for i, (child, sha) in enumerate(zip(children, shas)):
            self.publish_descendant(child, source=str(i + 1) * 40, sha=sha)
        other_branch = self.receipt_for(branch='other', source='7' * 40)
        self.block('other-branch', wait={'kind': 'ci', 'publication_id': other_branch['publication_id'],
                                        'checks': ['unit', 'lint']})
        items = [self.block(str(i)) for i in range(8)]
        seen = []
        def reader(settings, op, params):
            seen.append((params['branch'], params['sha']))
            if len(seen) == 1:
                raise Denied(f"/tmp/private/path for {items[0]['id']}: arbitrary adapter note")
            return {'checks': []}
        for _ in range(3):
            before = len(seen)
            result, _ = self.poll(reader=reader)
            self.assertEqual(result['polled'], 2)
            self.assertEqual(len(seen) - before, 2)
            self.assertEqual(len(set(seen[before:])), 2)
            if before == 0:
                self.assertEqual(result['errors'], ['denied'])
                rendered = json.dumps(result)
                self.assertNotIn(items[0]['id'], rendered)
                self.assertNotIn('/tmp/private/path', rendered)
                self.assertNotIn('arbitrary adapter note', rendered)
        self.assertEqual(set(seen[:4]), {('published', sha) for sha in set(shas)} | {('other', SHA)})
        self.assertEqual(set(self.state), {'last_ci_wait_poll', 'ci_wait_cursor'})
        # Only non-terminal publication notices remain; no terminal CI result.
        self.assertFalse([event for event in ci_waits.pending(self.store, 'worker') if event['kind'] == 'ci'])

    def test_duplicate_candidates_share_read_but_keep_exact_per_item_receipt_evidence(self):
        first = self.descendant('first')
        second = self.descendant('second')
        receipts = [self.publish_descendant(first), self.publish_descendant(second, source='1' * 40)]
        descendant_waiter = self.block('descendant')
        # These exact waits share status with the descendant waiter but must
        # retain their own independently selected publication receipts.
        exact = [self.block(str(i), wait={**self.wait, 'snapshot_id': snapshot['id']})
                 for i, snapshot in enumerate((first, second))]
        items = [descendant_waiter, *exact]
        result, reader = self.poll()
        reader.assert_called_once_with(self.config.vcs, 'status', {'branch': 'published', 'sha': SHA})
        self.assertEqual(result['polled'], 1)
        self.assertEqual(result['observed'], len(items))
        events = [event for event in ci_waits.pending(self.store, 'worker') if event['kind'] == 'ci']
        self.assertEqual({event['work_item'] for event in events}, {item['id'] for item in items})
        self.assertEqual(len({event['evidence_digest'] for event in events}), len(items))
        event = self.terminal_payload(descendant_waiter)
        self.assertIn(event['observed_snapshot']['snapshot_id'], {first['id'], second['id']})
        self.assertEqual(event['snapshot_relation'], 'strict_descendant')
        for item, receipt in zip(exact, receipts):
            event = self.terminal_payload(item)
            self.assertEqual(event['publication_id'], receipt['publication_id'])
            self.assertEqual(event['snapshot_relation'], 'exact')
        for item in items:
            self.assertEqual(self.store.get(item['id']), item)

    def test_poll_builds_a_fresh_inventory_after_a_same_name_change(self):
        item = self.block()
        self.block("second")
        child = self.descendant("fresh observation child")
        receipt = self.publish_descendant(child)
        result, _ = self.poll()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["observed"], 2)
        # Terminal waiters share one inventory within each scan, never across scans.
        with patch.object(Publication, "_read_key_index", wraps=Publication._read_key_index) as reads:
            self.assertEqual(len(ci_waits.pending(self.store, "worker")), 2)
            self.assertEqual(reads.call_count, 1)
            self.poll_without_observation()
            self.assertEqual(reads.call_count, 2)
        path = self.project.root / "evidence" / "publications" / (receipt["publication_id"] + ".external.json")
        path.write_bytes(b"{}")
        result, adapter = self.poll()
        self.assertFalse(result["ok"])
        self.assertEqual(result["observed"], 0)
        adapter.assert_not_called()
        # A reused observation would still see the old receipt and freeze it.
        with self.assertRaises(Denied):
            ci_waits.terminal_evidence(self.store, item)

    def test_poll_cannot_skip_candidate_validation(self):
        self.block()
        self.receipt_for()
        with patch.object(Publication, "_validated_receipt", side_effect=Denied("candidate refused")) as validations:
            result, adapter = self.poll()
        self.assertTrue(validations.called)
        self.assertFalse(result["ok"])
        self.assertEqual(result["observed"], 0)
        adapter.assert_not_called()

class HolderOnlyCiWaitTests(CiWaitFixture):
    repository = "e" * 64

    def setUp(self):
        super().setUp()
        self.config.vcs.update(ci_branch="published")
        self.project.settings["vcs"] = {"lineage_target": {
            "repository": self.repository, "remote": "origin", "target_ref": "refs/heads/main", "version": 1}}
        worker = self.config.roles["worker"]
        self.config.roles["worker"] = dataclasses.replace(worker, capabilities=(*worker.capabilities, "vcs_request"))

    def empty_inventory(self, **changes):
        return {"branch": "published", "sha": SHA, "complete": True, "checks": [],
                "ci_inventory": {"repository": self.repository, "branch": "published",
                                 "sha": SHA, "complete": True, "run_count": 0}, **changes}

    def block_both(self):
        snapshot = self.snapshot = self.project.snapshots.get()
        self.receipt_for()
        self.publication_wait = {"kind": "publication_ci", "snapshot_id": snapshot["id"], "checks": ["unit", "lint"]}
        return self.block(), self.block("publication", wait=self.publication_wait)

    def test_empty_inventory_makes_waits_ready_and_stays_off_public_status(self):
        with (patch("mizu.host_drivers.invoke") as adapter,
              patch("mizu_development.vcs_reads.ci_reachable",
                    return_value={"answer": "yes", "reason": ""})):
            items = self.block_both()
            self.assertEqual(open_pages.page_ready(self.store, role_name="worker")["total"], 0)
            reader = Mock(return_value=self.empty_inventory())
            _, reader = self.poll(reader=reader)
            reader.assert_called_once()
            self.assert_readiness(items, True)
            blocked = open_pages.blocked_liveness(self.store)
            self.assertEqual(blocked["counts"]["pending"], 2)
            self.assertEqual({row["id"] for row in blocked["items"]}, {item["id"] for item in items})
            self.assertEqual(open_pages.page_ready(self.store, role_name="reviewer")["total"], 0)
            for item in items:
                self.assertEqual(self.store.get(item["id"]), item)
            self.assertIs(_writer_wait_liveness(self.project, self.config.roles["worker"]), False)
            adapter.assert_not_called()
        with patch("mizu.host_drivers.invoke", return_value=self.empty_inventory()) as adapter:
            ci_waits.poll(self.config, self.project, {}, now=1000, interval=15)
            adapter.assert_called_once()
            self.assert_readiness(items, True)
            data = vcs_responses.read_via_driver(self.config, "status", {"branch": "published", "sha": SHA})
        self.assertNotIn("ci_inventory", data)

    def observe(self, **changes):
        result, reader = self.poll(reader=Mock(return_value=self.empty_inventory(**changes)))
        self.assertTrue(result["ok"], result)
        return reader

    def observe_readiness(self, items, ready, **changes):
        reader = self.observe(**changes)
        self.assert_readiness(items, ready)
        return reader

    def assert_readiness(self, items, ready):
        page = open_pages.page_ready(self.store, role_name="worker")
        self.assertTrue(page["coverage_complete"], page)
        self.assertEqual(page["total"], len(items) if ready else 0, page)
        rows = {row["id"]: row for row in page["items"]}
        for item in items:
            if not ready:
                live = waits.liveness(self.store, item["wait"], None, item=item)
                self.assertIsNone(live.get("self_resolvable"))
                continue
            row = rows[item["id"]]
            self.assertEqual(row["status"], "blocked")
            self.assertEqual(row["wait"], item["wait"])
            self.assertEqual(row["blocked_since"], item["blocked_since"])
            live = row["wait_liveness"]
            self.assertEqual(live["state"], "pending")
            self.assertEqual(live["self_resolvable"], "sole_requester_ci")

    def test_same_live_wait_rewrite_is_immediately_ready_without_adapter_calls(self):
        items = self.block_both()
        self.observe()
        with (patch("mizu.host_drivers.invoke") as adapter,
              patch("mizu_development.vcs_reads.ci_reachable",
                    return_value={"answer": "yes", "reason": ""})):
            refreshed = []
            for item, wait in zip(items, (self.wait, self.publication_wait)):
                record = self.store.transition(item["id"], expected_rev=item["rev"], status="blocked",
                                               actor="worker", wait=wait, scope="Confirm target", reason="Clarify scope")
                self.assertEqual(record["status"], "blocked")
                refreshed.append(record)
            self.assert_readiness(refreshed, True)
            changed = [self.store.transition(item["id"], expected_rev=item["rev"], status="blocked",
                                             actor="worker", wait={**wait, "checks": ["other"]},
                                             scope="Change checks", reason="Change target checks")
                       for item, wait in zip(refreshed, (self.wait, self.publication_wait))]
            self.assert_readiness(changed, False)
            adapter.assert_not_called()

    def test_complete_run_inventory_delivers_missing_check_without_request(self):
        items = self.block_both()
        inventory = {"repository": self.repository, "branch": "published", "sha": SHA, "complete": True, "run_count": 1}
        run = {"run_id": "run-1", "sha": SHA, "status": "completed", "conclusion": "success"}
        reported_name = "Offline checks / core (ubuntu-24.04, 3.11)"
        data = {"branch": "published", "sha": SHA, "complete": True,
                "checks": [{"check": "unit", "sha": SHA, "state": "success", "run": "run-1"},
                           {"check": reported_name, "sha": SHA, "state": "success", "run": "run-1"},
                           {"check": "other-revision", "sha": "d" * 40,
                            "state": "success", "run": "other-run"}],
                "runs": [run], "ci_inventory": inventory}
        self.clock += 30
        with patch("mizu.host_drivers.invoke", return_value=data) as adapter:
            result = ci_waits.poll(self.config, self.project, self.state, now=self.clock, interval=15)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["observed"], len(items))
        adapter.assert_called_once()

        for item in items:
            with self.subTest(item=item["id"]):
                event = self.terminal_payload(item)
                self.assertEqual(event["conclusion"], "failure")
                checks = {row["check"]: row for row in event["checks"]}
                self.assertEqual(checks["unit"]["state"], "success")
                self.assertEqual(checks["lint"], { "check": "lint", "sha": SHA, "state": "missing", "terminal": True})
                self.assertEqual(event["ci_inventory"], inventory)
                self.assertEqual(event["run_inventory"], [run])
                self.assertEqual({row["check"] for row in event["reported_checks"]}, {"unit", reported_name})
                self.assertFalse(event["reported_checks_truncated"])
                self.assertEqual(self.store.get(item["id"]), item)

        delivery = self.delivery_context()
        terminal = [event for event in delivery.wait_events if event["kind"] == "ci"]
        self.assertEqual({event["work_item"] for event in terminal}, {item["id"] for item in items})
        self.assertTrue(all(event["conclusion"] == "failure" for event in terminal))
        delivered = next(event for event in terminal if event["work_item"] == items[0]["id"])
        self.assertIn(reported_name, {row["check"] for row in delivered["reported_checks"]})

        # A missing-check terminal row is not accepted after its inventory proof
        # is removed, even though the shared delivery was already captured.
        evidence_path = ci_waits._path(self.store, items[0])
        original = read_json(evidence_path)
        for field in ("run_inventory", "reported_checks"):
            with self.subTest(missing_field=field):
                evidence = dict(original)
                del evidence[field]
                write_json(evidence_path, evidence)
                with self.assertRaises(Denied):
                    ci_waits.terminal_evidence(self.store, items[0])

    def test_missing_check_context_is_bounded_and_marks_truncation(self):
        item = self.block(wait={**self.wait, "checks": ["absent"]})
        run = {"run_id": "run-1", "sha": SHA, "status": "completed", "conclusion": "success"}
        names = [f"job-{index:02d}" for index in range(ci_waits.MAX_REPORTED_CHECKS + 8)]
        checks = [{"check": name, "sha": SHA, "state": "success", "run": "run-1"} for name in names]
        data = {"branch": "published", "sha": SHA, "complete": True, "checks": checks,
                "runs": [run], "ci_inventory": {"repository": self.repository,
                    "branch": "published", "sha": SHA, "complete": True, "run_count": 1}}
        result, _ = self.poll(reader=Mock(return_value=data))
        self.assertEqual(result["observed"], 1)
        event = self.terminal_payload(item)
        self.assertEqual(len(event["reported_checks"]), ci_waits.MAX_REPORTED_CHECKS)
        self.assertTrue(event["reported_checks_truncated"])
        self.assertEqual({row["check"] for row in event["reported_checks"]},
                         set(sorted(names)[:ci_waits.MAX_REPORTED_CHECKS]))

    def test_absent_check_stays_pending_without_complete_concluded_run_inventory(self):
        item = self.block(wait={**self.wait, "checks": ["never-reported"]})
        base = {"branch": "published", "sha": SHA, "complete": True, "checks": []}
        completed = {"run_id": "run-1", "sha": SHA, "status": "completed", "conclusion": "success"}
        active = {"run_id": "run-1", "sha": SHA, "status": "in_progress", "conclusion": None}
        cases = {
            "empty": {**base, "runs": [], "ci_inventory": {"repository": self.repository,
                       "branch": "published", "sha": SHA, "complete": True, "run_count": 0}},
            "active": {**base, "runs": [active], "ci_inventory": {"repository": self.repository,
                        "branch": "published", "sha": SHA, "complete": True, "run_count": 1}},
            "wrong count": {**base, "runs": [completed], "ci_inventory": {"repository": self.repository,
                             "branch": "published", "sha": SHA, "complete": True, "run_count": 2}},
            "partial": {**base, "complete": False, "runs": [completed],
                        "ci_inventory": {"repository": self.repository, "branch": "published",
                                         "sha": SHA, "complete": True, "run_count": 1}},
            "check from unlisted run": {**base,
                        "checks": [{"check": "unit", "sha": SHA, "state": "success", "run": "other"}],
                        "runs": [completed],
                        "ci_inventory": {"repository": self.repository, "branch": "published",
                                         "sha": SHA, "complete": True, "run_count": 1}},
        }
        for label, data in cases.items():
            with self.subTest(label=label):
                result, reader = self.poll(reader=Mock(return_value=data))
                self.assertEqual(result["observed"], 0, result)
                self.assertIsNone(ci_waits.terminal_evidence(self.store, item))
                reader.assert_called_once()

    def test_new_nonempty_partial_or_wrong_observation_revokes_absence(self):
        items = self.block_both()
        good = self.empty_inventory()["ci_inventory"]
        for label, changes in {
            "positive inventory with no checks": {"ci_inventory": {**good, "run_count": 1}},
            "queued check contradicts inventory": {"checks": self.rows("queued")},
            "other SHA rows were not an empty inventory": {"checks": self.rows(sha="d" * 40)},
            "no run attestation": {"ci_inventory": None},
            "wrong repository": {"ci_inventory": {**good, "repository": "a" * 64}},
            "wrong branch": {"branch": "wrong"},
            "missing SHA echo": {"sha": None},
            "different inventory SHA": {"ci_inventory": {**good, "sha": "c" * 40}},
            "partial checks": {"complete": False},
            "truncated inventory": {"ci_inventory": {**good, "truncated": True}},
            "unfinished page": {"cursor": "more"},
            "ambiguous run count": {"ci_inventory": {**good, "run_count": False}},
        }.items():
            with self.subTest(label=label):
                self.observe_readiness(items, True)
                self.observe_readiness(items, False, **changes).assert_called_once()

    def deny_witness_unlink(self, *, witness=None, directory=None, record=None):
        unlink = Path.unlink

        def deny_witness_unlink(path, *args, **kwargs):
            if witness is not None and path == witness:
                raise PermissionError(errno.EACCES, "advisory witness unlink denied")
            if directory is not None and path.parent == directory:
                if record is not None:
                    record.append(path)
                raise PermissionError(errno.EACCES, "advisory witness unlink denied")
            return unlink(path, *args, **kwargs)

        return deny_witness_unlink

    def test_unlink_failure_revokes_absence_without_interrupting_poll(self):
        items = self.block_both()
        witness = ci_waits._absence_path(self.store, items[0]["id"])
        deny_witness_unlink = self.deny_witness_unlink(witness=witness)
        with patch("mizu_development.ci_waits.time", return_value=100):
            for state in ("queued", "success"):
                with self.subTest(state=state):
                    self.observe_readiness(items, True)
                    with patch.object(Path, "unlink", deny_witness_unlink):
                        result, reader = self.poll(rows=self.rows(state))
                    self.assertTrue(result["ok"], result)
                    reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
                    if state == "queued":
                        self.assertEqual(result["observed"], 0)
                        self.assert_readiness(items, False)
                    else:
                        self.assertEqual(result["observed"], len(items))
                        self.assertEqual({event["work_item"] for event in ci_waits.pending(self.store, "worker")},
                                         {item["id"] for item in items})

    def test_unwritable_absence_evidence_revokes_witnesses_without_interrupting_poll(self):
        items = self.block_both()
        directory = ci_waits._absence_dir(self.store)
        generation_path = ci_waits._absence_generation_path(self.store)
        requests = ci_requests.CiRequests(self.store.root)
        write = ci_waits.write_json
        unlinks, writes = [], []
        deny_witness_unlink = self.deny_witness_unlink(directory=directory, record=unlinks)

        def deny_witness_write(path, *args, **kwargs):
            if path.parent == directory:
                writes.append(path)
                raise PermissionError(errno.EACCES, "advisory witness write denied")
            return write(path, *args, **kwargs)

        def deny_absence_write(path, *args, **kwargs):
            if path.parent == directory or path == generation_path:
                raise PermissionError(errno.EACCES, "advisory absence write denied")
            return write(path, *args, **kwargs)

        # Denied witness replacement advances the generation; denied absence
        # writes leave it to CI activity to revoke the witnesses instead.
        for deny_write, generation_advances in ((deny_witness_write, True), (deny_absence_write, False)):
            with self.subTest(deny_write=deny_write.__name__), \
                    patch("mizu_development.ci_waits.time", return_value=100):
                unlinks.clear()
                writes.clear()
                self.observe_readiness(items, True)
                witnesses = [ci_waits._absence_path(self.store, item["id"]) for item in items]
                original = [path.read_bytes() for path in witnesses]
                generation = read_json(generation_path)["generation"]
                activity = requests.activity()
                with (patch.object(Path, "unlink", deny_witness_unlink),
                      patch.object(ci_waits, "write_json", deny_write)):
                    result, reader = self.poll(rows=self.rows("queued"))
                self.assertTrue(result["ok"], result)
                reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
                self.assertEqual(result["observed"], 0)
                self.assertEqual([path.read_bytes() for path in witnesses], original)
                if generation_advances:
                    self.assertCountEqual(unlinks, witnesses)
                    self.assertCountEqual(writes, witnesses)
                    self.assertNotEqual(read_json(generation_path)["generation"], generation)
                else:
                    self.assertEqual(read_json(generation_path)["generation"], generation)
                    self.assertNotEqual(requests.activity(), activity)
                self.assertEqual([event["kind"] for event in ci_waits.pending(self.store, "worker")],
                                 ["publication_recorded"])  # no terminal CI delivery
                self.assert_readiness(items, False)
                self.observe_readiness(items, True).assert_called_once()

    def test_unreadable_stale_and_retargeted_observations_fail_closed(self):
        items = self.block_both()
        with patch("mizu_development.ci_waits.time", return_value=100):
            self.observe_readiness(items, True)
            result, _ = self.poll(reader=Mock(side_effect=Denied("adapter unavailable")))
            self.assertFalse(result["ok"])
            self.assert_readiness(items, False)
            self.observe()
            driver = self.config.drivers["vcs_wait"]
            for change in ({"command": ("different-driver",)}, {"roles": ("worker",)},
                           {"observation_queue": "events"}):
                with self.subTest(change=change), patch.dict(
                        self.config.drivers, vcs_wait=dataclasses.replace(driver, **change)):
                    self.assert_readiness(items, False)
            with patch.dict(self.config.vcs, command=[]):
                self.assert_readiness(items, False)
            with patch.dict(self.project.settings, vcs={}):
                self.assert_readiness(items, False)
            with patch.dict(self.project.settings["vcs"]["lineage_target"], repository="c" * 64):
                self.assert_readiness(items, False)
            # An unreadable optional record does not veto a normal finish.
            self.assert_readiness(items, True)
            path = ci_waits._absence_path(self.store, items[0]["id"])
            path.write_bytes(b"unreadable")
            page = open_pages.page_ready(self.store, role_name="worker")
            self.assertTrue(page["coverage_complete"])
            self.assertEqual([row["id"] for row in page["items"]], [items[1]["id"]])
            self.observe()
        with patch("mizu_development.ci_waits.time", return_value=100 + self.config.vcs["poll_interval_seconds"]):
            self.assert_readiness(items, False)

    def test_publication_observation_requires_unique_exact_receipt_not_a_descendant(self):
        self.snapshot = self.project.snapshots.get()
        item = self.block(wait={"kind": "publication_ci", "snapshot_id": self.snapshot["id"],
                               "checks": ["unit", "lint"]})
        self.observe().assert_not_called()
        self.assert_readiness([item], False)
        child = self.descendant("Descendant with receipt")
        self.receipt_for(code_digest=child["code_digest"], source="e" * 40, sha="d" * 40)
        inventory = self.empty_inventory()["ci_inventory"]
        self.observe(sha="d" * 40, ci_inventory={**inventory, "sha": "d" * 40}).assert_called_once()
        self.assert_readiness([item], False)
        self.receipt_for()
        self.observe()
        self.assert_readiness([item], True)
        self.receipt_for(source="f" * 40)  # Ambiguous even when both receipts name the same SHA.
        self.assert_readiness([item], False)
        self.observe()
        self.assert_readiness([item], False)

    def request(self, ledger, workflow):
        publication = self.receipt["publication_id"]
        identity = ci_requests.request_id(publication, SHA, [workflow])
        stamp = "2024-01-01T00:00:00+00:00"
        marker = {**ci_binding(identity, publication), "sha": SHA,
                  "workflows": [workflow], "dispatched_at": stamp,
                  "attempt": 1, "covered": []}
        ledger.mark_dispatch(identity, marker)
        return identity, {k: v for k, v in marker.items() if k != "dispatched_at"} | {"requested_at": stamp}

    def test_dispatch_race_unresolved_attempt_and_resolution_invalidate_absence(self):
        items = self.block_both()
        self.observe_readiness(items, True)
        ledger = ci_requests.CiRequests(self.project.root)
        first, outcome = self.request(ledger, "unit")
        self.assert_readiness(items, False)
        self.observe_readiness(items, False)
        # Unresolved means dispatch only: no request record is stored.
        self.assertIsNone(ledger.outcome(first))
        self.observe_readiness(items, False)
        ledger.record_outcome(first, {**outcome, "outcome": "not_dispatched", "runs": [],
                               "reason_code": "provider_rejected"})
        self.assert_readiness(items, False)  # Must repoll, not reuse the pre-dispatch observation.
        self.observe()
        with patch.object(ci_requests.CiRequests, "_rows", side_effect=AssertionError("ready read scanned requests")):
            self.assert_readiness(items, True)

        def race(*_args):
            identity, outcome = self.request(ledger, "lint")
            ledger.record_outcome(identity, {**outcome, "runs": [{"workflow": "lint", "run_id": "run-1",
                                  "head_sha": SHA, "url": "https://ci.invalid/1"}]})
            self.assertIsNotNone(ledger.outcome(identity))
            return self.empty_inventory()

        self.poll(reader=Mock(side_effect=race))
        self.assert_readiness(items, False)

    def test_incomplete_request_ledger_scan_is_not_a_quiet_ledger(self):
        items = self.block_both()
        ledger = ci_requests.CiRequests(self.project.root)
        identity, outcome = self.request(ledger, "unit")
        ledger.record_outcome(identity, {**outcome, "outcome": "not_dispatched", "runs": [],
                                         "reason_code": "provider_rejected"})
        policy = dataclasses.replace(self.config.ci_requests, name_processing_limit=1)
        with patch.object(self, "config", dataclasses.replace(self.config, ci_requests=policy)):
            self.observe_readiness(items, False)
        self.observe_readiness(items, True)
        write_json(ledger._path("1" * 64, "dispatch"), {"malformed": True, "attempt": 1, "covered": []})
        self.observe_readiness(items, False)

    def test_host_driver_grant_and_scope_are_reevaluated_at_use(self):
        items = self.block_both()
        self.observe()
        worker = self.config.roles["worker"]
        reviewer = self.config.roles["reviewer"]
        competing = dataclasses.replace(reviewer, workspace="read", interval_seconds=60,
                                       capabilities=(*reviewer.capabilities, "vcs_request"))
        configured_drivers = dict(self.config.drivers)
        disabled_drivers = {name: driver for name, driver in configured_drivers.items() if name != "ci_dispatch"}
        self.config = dataclasses.replace(self.config, drivers=disabled_drivers)
        self.project.config = self.config
        self.assert_readiness(items, False)
        self.config = dataclasses.replace(self.config, drivers=configured_drivers)
        self.project.config = self.config
        self.store = self.project.work_items
        with patch.dict(self.config.roles, worker=dataclasses.replace(
                worker, capabilities=tuple(cap for cap in worker.capabilities if cap != "vcs_request"))):
            self.assert_readiness(items, False)
        with patch.dict(self.config.roles, reviewer=competing):
            self.assert_readiness(items, False)
            with patch.object(self.project, "roles", [role for role in self.project.roles if role != "reviewer"]):
                self.assert_readiness(items, True)
        with patch.dict(self.config.roles, reviewer=dataclasses.replace(reviewer, workspace="write",
                                                                        interval_seconds=60)):
            self.assert_readiness(items, True)

class CiRequestStateSurfaceTests(CiWaitFixture):
    """Receipt-pinned kind=ci request state on all three surfaces."""

    def transition_block(self, seed_id, *, wait=None, config=None):
        ctx = self.context()
        if config is not None:
            ctx.config = config
        return ctx.dispatch("work_items_transition", {
            "id": seed_id, "expected_rev": 1, "status": "blocked",
            "wait": self.wait if wait is None else wait})

    def decorated(self, *, config=None, holder="worker", page=None):
        page = self.store.page_open(limit=25) if page is None else page
        decorated = work_rows.decorate_open(page, self.store, config or self.config, holder)
        return decorated, {row["id"]: row for row in decorated["items"]}

    def corrupt_marker(self, identity=None):
        if identity is None:
            identity, _ = self.marker_for(self.publication.id, SHA, ("unit",), persist=True)
        path = self.project.root / "evidence" / "ci-requests" / f"{identity}.dispatch.json"
        bad = json.loads(path.read_text())
        bad["sha"] = "c" * 40
        path.write_text(json.dumps(bad))
        return identity

    def test_transition_reports_request_state_without_persisting(self):
        cases = ((self.wait, False, {"state": "not_requested", "request_ids": [], "truncated": False}),
                 (self.wait, True, {"state": "unresolved", "request_ids": [], "truncated": False}),
                 ({"kind": "code_change"}, False, None))
        for wait, marked, expected in cases:
            with self.subTest(wait=wait, marked=marked):
                if marked:
                    identity, _ = self.marker_for(self.publication.id, SHA, ("unit",), persist=True)
                    expected = {**expected, "request_ids": [identity]}
                seed = self.store.create(
                    actor="worker", idempotency_key=f"t-{marked}-{wait['kind']}", title="T")["record"]["work_item"]
                item = self.transition_block(seed["id"], wait=wait)
                if expected is None:
                    self.assertNotIn("ci_request_state", item)
                    self.assertEqual(self.store.get(seed["id"])["wait"], item["wait"])
                    # Direct store transitions also carry no derived fact.
                    seed2 = self.store.create(
                        actor="worker", idempotency_key="plain2", title="Plain2")["record"]["work_item"]
                    direct = self.store.transition(seed2["id"], expected_rev=1, status="blocked", actor="worker",
                                                   wait=wait)
                    self.assertNotIn("ci_request_state", direct)
                    self.assertEqual(self.store.get(seed2["id"]), direct)
                    continue
                self.assertEqual(item["ci_request_state"], expected)
                stored = self.store.get(item["id"])
                self.assertEqual(stored["wait"], item["wait"])
                self.assertNotIn("ci_request_state", stored)
                if not marked:
                    self.assertNotIn("ci_request_state", canonical(stored).decode())
                    # Direct store records never carry the derived fact.
                    direct = self.store.current(item["id"])
                    self.assertNotIn("ci_request_state", direct)

    def test_unknown_request_evidence_is_read_only_on_transition_and_status(self):
        for case in ("invalid-marker", "missing-index"):
            if case == "missing-index":
                self.setUp()
            with self.subTest(case=case):
                seek_dir = self.project.root / "evidence" / "ci-requests" / "seek"
                if case == "invalid-marker":
                    self.corrupt_marker()
                    seek_before = sorted(seek_dir.iterdir())
                    with patch("mizu_development.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
                        seed = self.store.create(
                            actor="worker", idempotency_key="t-bad", title="T")["record"]["work_item"]
                        item = self.transition_block(seed["id"])
                    self.assertEqual(item["ci_request_state"]["state"], "unknown")
                    before = self.store.get(item["id"])
                    self.assertNotIn("ci_request_state", before)
                    with patch("mizu_development.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")), \
                         patch("mizu_development.vcs_responses.read_via_driver", side_effect=AssertionError("no adapter")):
                        diagnostics = ci_waits.status_diagnostics(
                            self.store, "worker", self.receipt, {"checks": self.rows()},
                            policy=self.config.ci_requests)
                    self.assertEqual(diagnostics["ci_request_state"]["state"], "unknown")
                    self.assertEqual(sorted(seek_dir.iterdir()), seek_before)
                    # Status never writes, transitions, or acknowledges.
                    self.assertEqual(self.store.get(item["id"]), before)
                    self.assertFalse(ci_waits._path(self.store, item).exists())
                else:
                    seek = seek_dir / f"{self.publication.id}.json"
                    seek.unlink()
                    self.assertFalse(seek.exists())
                    with patch("mizu_development.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")), \
                         patch("mizu_development.vcs_responses.read_via_driver", side_effect=AssertionError("no adapter")):
                        seed = self.store.create(
                            actor="worker", idempotency_key="t-miss", title="T")["record"]["work_item"]
                        item = self.transition_block(seed["id"])
                    self.assertEqual(item["ci_request_state"]["state"], "unknown")
                    self.assertFalse(seek.exists())
                    stored = self.store.get(item["id"])
                    self.assertEqual(stored["wait"], item["wait"])

    def test_opening_decorates_only_holder_matching_preserving_pagination(self):
        mine = self.block(key="mine")
        foreign = self.block(key="foreign", actor="editor", wait={**self.wait, "checks": ["private"]})
        # Without a matching request the holder sees not_requested, never a guess.
        _, by_id = self.decorated()
        self.assertEqual(by_id[mine["id"]]["ci_request_state"],
                         {"state": "not_requested", "request_ids": [], "truncated": False})
        identity, _ = self.marker_for(self.publication.id, SHA, ("unit",), persist=True)
        page = self.store.page_open(limit=25)
        total, truncated, overflow, cursor = (page["total"], page["truncated"], page["overflow_count"], page["cursor"])
        order = [row["id"] for row in page["items"]]
        before = canonical(page).decode()
        with patch.object(work_rows, "request_state") as lookup:
            self.assertIs(work_rows.decorate_open(page, self.store, self.config, "other"), page)
            lookup.assert_not_called()
        decorated, by_id = self.decorated(page=page)
        self.assertEqual([row["id"] for row in decorated["items"]], order)
        self.assertEqual((decorated["total"], decorated["truncated"], decorated["overflow_count"], decorated["cursor"]),
                         (total, truncated, overflow, cursor))
        # Original page is untouched; the visible fact is part of the generation inputs.
        self.assertEqual(canonical(page).decode(), before)
        self.assertNotIn("ci_request_state", before)
        self.assertEqual(by_id[mine["id"]]["ci_request_state"],
                         {"state": "unresolved", "request_ids": [identity], "truncated": False})
        self.assertNotIn("ci_request_state", by_id[foreign["id"]])
        # Other holder sees their own wait, not mine.
        _, by_id2 = self.decorated(holder="editor", page=page)
        self.assertIn("ci_request_state", by_id2[foreign["id"]])
        self.assertNotIn("ci_request_state", by_id2[mine["id"]])
        # Corrupt evidence reports unknown, never not_requested.
        self.corrupt_marker(identity)
        _, by_id3 = self.decorated(page=page)
        self.assertEqual(by_id3[mine["id"]]["ci_request_state"]["state"], "unknown")

    def test_status_no_request_and_matching_are_holder_only_bounded(self):
        self.assertEqual(work_rows.request_state(self.store, self.publication.id, SHA),
                         {"state": "unknown", "request_ids": [], "truncated": False})
        item = self.block()
        foreign = self.block("foreign", actor="editor", wait={**self.wait, "checks": ["private"]})
        data = {"checks": self.rows()}
        diagnostics = ci_waits.status_diagnostics(self.store, "worker", self.receipt, data,
                                                   policy=self.config.ci_requests)
        self.assertEqual(diagnostics["ci_request_state"],
                         {"state": "not_requested", "request_ids": [], "truncated": False})
        self.assertEqual([row["work_item"] for row in diagnostics["items"]], [item["id"]])
        identity, _ = self.marker_for(self.publication.id, SHA, ("unit",), persist=True)
        diagnostics2 = ci_waits.status_diagnostics(self.store, "worker", self.receipt, data,
                                                   policy=self.config.ci_requests)
        self.assertEqual(diagnostics2["ci_request_state"],
                         {"state": "unresolved", "request_ids": [identity], "truncated": False})
        # Other holder gets their own page; our item never leaks there.
        diagnostics_foreign = ci_waits.status_diagnostics(self.store, "editor", self.receipt, data,
                                                        policy=self.config.ci_requests)
        self.assertEqual([row["work_item"] for row in diagnostics_foreign["items"]], [foreign["id"]])
        self.assertEqual(diagnostics_foreign["ci_request_state"]["state"], "unresolved")
        self.assertNotIn(item["id"], canonical(diagnostics_foreign).decode())

    def write_reserve(self, publication_id, sha, markers, attempt=1):
        from mizu_development.ci_requests import RESERVE_VERSION, request_id
        from mizu.fs import write_json as _write
        workflows = sorted(m["workflows"][0] for m in markers)
        batch = request_id(publication_id, sha, workflows, attempt)
        intent = {"version": RESERVE_VERSION, "batch": batch, "publication_id": publication_id,
                  "sha": sha, "attempt": attempt, "markers": markers}
        path = self.project.root / "evidence" / "ci-requests" / "seek" / f"{publication_id}.reserve.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        _write(path, intent)
        return batch

    def marker_for(self, publication_id, sha, workflows=("unit",), attempt=1, persist=False):
        from mizu_development.ci_requests import CiRequests, request_id
        identity = request_id(publication_id, sha, list(workflows), attempt)
        marker = {**ci_binding(identity, publication_id), "sha": sha,
                  "workflows": list(workflows), "dispatched_at": "2026-10-20T00:00:00+00:00",
                  "attempt": attempt, "covered": []}
        if persist:
            CiRequests(self.project.root, self.config.ci_requests).mark_dispatch(identity, marker)
        return identity, marker

    def test_reservation_pending_never_not_requested_on_all_surfaces(self):
        # No markers, only a pending reservation: all surfaces report unknown, never not_requested.
        _, marker = self.marker_for(self.publication.id, SHA, ("unit",))
        self.write_reserve(self.publication.id, SHA, [marker])
        before_seek = sorted((self.project.root / "evidence" / "ci-requests" / "seek").iterdir())
        with patch("mizu_development.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")), \
             patch("mizu_development.vcs_responses.read_via_driver", side_effect=AssertionError("no adapter")):
            seed = self.store.create(actor="worker", idempotency_key="r-pend", title="R")["record"]["work_item"]
            item = self.transition_block(seed["id"])
            self.assertEqual(item["ci_request_state"]["state"], "unknown")
            reserve_path = (self.project.root / "evidence" / "ci-requests" / "seek"
                            / f"{self.publication.id}.reserve.json")
            self.assertTrue(reserve_path.exists())
            # Opening decorates with unknown, preserving pagination.
            page = self.store.page_open(limit=25)
            decorated = work_rows.decorate_open(page, self.store, self.config, "worker")
            by_id = {row["id"]: row for row in decorated["items"]}
            # The blocked item is decorated; others without CI waits are untouched.
            self.assertEqual(by_id[seed["id"]]["ci_request_state"]["state"], "unknown")
            self.assertEqual(decorated["total"], page["total"])
            # Exact status is holder-only and read-only.
            data = {"checks": self.rows()}
            diagnostics = ci_waits.status_diagnostics(self.store, "worker", self.receipt, data,
                                                       policy=self.config.ci_requests)
            self.assertIsNotNone(diagnostics)
            self.assertEqual(diagnostics["ci_request_state"]["state"], "unknown")
            self.assertEqual(sorted((self.project.root / "evidence" / "ci-requests" / "seek").iterdir()), before_seek)
            self.assertNotIn("ci_request_state", self.store.get(seed["id"]))
        # Invalid reservation evidence is unknown too, never not_requested.
        reserve_path.write_text("corrupt")
        with patch("mizu_development.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            seed = self.store.create(actor="worker", idempotency_key="r-inv", title="R")["record"]["work_item"]
            item = self.transition_block(seed["id"])
        self.assertEqual(item["ci_request_state"]["state"], "unknown")

    def test_sibling_transition_reports_unresolved_or_unknown_state(self):
        from mizu_development.ci_requests import CiRequests
        cases = (
            # label, resolved attempt, corrupt sibling SHA, expected state, expected request ids
            ("resolved sibling leaves the other unresolved", 2, None, "unresolved", (1, 2)),
            ("corrupt sibling is unknown beside a resolved one", 1, "c" * 40, "unknown", (1,)),
        )
        for label, resolved_attempt, corrupt_sha, state, expected_attempts in cases:
            with self.subTest(label=label):
                self.setUp()  # Each case is an independent offline project.
                pub, sha = self.publication.id, SHA
                first, m1 = self.marker_for(pub, sha, ("unit",), attempt=1)
                second, m2 = self.marker_for(pub, sha, ("unit",), attempt=2)
                store = CiRequests(self.project.root, self.config.ci_requests)
                store.mark_dispatch(first, m1)
                store.mark_dispatch(second, m2)
                resolved = (first, second)[resolved_attempt - 1]
                store.record_outcome(resolved, {
                    **ci_binding(resolved, pub), "sha": sha,
                    "workflows": ["unit"], "requested_at": "2026-10-20T00:01:00+00:00",
                    "attempt": resolved_attempt, "covered": [],
                    "runs": [{"workflow": "unit", "run_id": "r1", "head_sha": sha,
                              "url": "https://ci.invalid/1"}]})
                if corrupt_sha:
                    path = self.project.root / "evidence" / "ci-requests" / f"{second}.dispatch.json"
                    bad = dict(m2)
                    bad["sha"] = corrupt_sha
                    path.write_text(json.dumps(bad))
                with patch("mizu_development.ci_requests.CiRequests.daily",
                           side_effect=AssertionError("no daily scan")):
                    seed = self.store.create(actor="worker", idempotency_key="r-sibling",
                                             title="R")["record"]["work_item"]
                    item = self.transition_block(seed["id"])
                self.assertEqual(item["ci_request_state"]["state"], state)
                for attempt in expected_attempts:
                    self.assertIn((first, second)[attempt - 1], item["ci_request_state"]["request_ids"])

    def test_lowering_limit_keeps_truthful_state_on_all_surfaces(self):
        import dataclasses
        from mizu_development.ci_requests import CiRequests
        pub, sha = self.publication.id, SHA
        first, m1 = self.marker_for(pub, sha, ("unit",), attempt=1)
        second, m2 = self.marker_for(pub, sha, ("lint",))
        request_store = CiRequests(self.project.root, self.config.ci_requests)
        request_store.mark_dispatch(first, m1)
        request_store.mark_dispatch(second, m2)
        tight_policy = EvidenceBounds(record_limit=1)
        state = work_rows.request_state(self.store, pub, sha, tight_policy)
        self.assertEqual(state["state"], "unresolved")
        self.assertEqual(set(state["request_ids"]), {first, second})
        tight_config = dataclasses.replace(self.config, ci_requests=tight_policy)
        # Transition with tight config.
        seed = self.store.create(actor="worker", idempotency_key="r-lim", title="R")["record"]["work_item"]
        with patch("mizu_development.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            item = self.transition_block(seed["id"], config=tight_config)
        self.assertEqual(item["ci_request_state"]["state"], "unresolved")
        # Opening with tight config.
        page = self.store.page_open(limit=25)
        decorated = work_rows.decorate_open(page, self.store, tight_config, "worker")
        by_id = {row["id"]: row for row in decorated["items"]}
        self.assertEqual(by_id[seed["id"]]["ci_request_state"]["state"], "unresolved")
        # Exact status with tight config.
        diagnostics = ci_waits.status_diagnostics(self.store, "worker", self.receipt, {"checks": self.rows()},
                                                   policy=tight_policy)
        self.assertEqual(diagnostics["ci_request_state"]["state"], "unresolved")

    def test_incomplete_active_index_initialization_does_not_block_exact_wait(self):
        from mizu_development.ci_requests import CiRequests

        policy = EvidenceBounds(record_limit=1)
        other_sha = "f" * 40
        other = Publication(self.project.root, "d" * 40, "e" * 64, "other",
                            "push", projection=public_source_identity({}))
        intent, _ = other.prepare("approval", "run")
        other.mark_dispatch()
        other.complete(intent, other_sha)
        ledger = CiRequests(self.project.root, self.config.ci_requests)
        for attempt in (1, 2):
            identity, marker = self.marker_for(other.id, other_sha, ("unit",), attempt=attempt)
            ledger.mark_dispatch(identity, marker)
            ledger.record_outcome(identity, {
                **ci_binding(identity, other.id), "sha": other_sha,
                "workflows": ["unit"], "requested_at": "2026-10-20T00:01:00+00:00",
                "attempt": attempt, "covered": [],
                "runs": [{"workflow": "unit", "run_id": f"other-{attempt}",
                          "head_sha": other_sha, "url": "https://ci.invalid/other"}]})
        self.assertFalse((ledger.root / ci_requests.SEEK_DIR / ci_requests.ACTIVE_INDEX_FILE).exists())
        self.config = dataclasses.replace(self.config, ci_requests=policy,
                                          vcs={**self.config.vcs, "change_stream_enabled": False})
        self.store.ci_request_settings = policy

        item = self.block("independent-exact-wait")
        result, reader = self.poll()
        self.assertFalse(result["ok"])  # The incomplete active inventory remains visible.
        self.assertIn("denied", result["errors"])
        self.assertEqual(result["observed"], 1)
        self.assertEqual(reader.call_count, 1)
        self.assertFalse((ledger.root / ci_requests.SEEK_DIR / ci_requests.ACTIVE_INDEX_FILE).exists())
        self.assertEqual(ci_waits.pending(self.store, "worker")[0]["work_item"], item["id"])

    def test_row_size_preserves_state_with_reduced_previews_then_omitted_ids(self):
        from mizu_development.work_rows import MAX_ROW_BYTES
        from mizu.fs import canonical
        # Build a holder row with large previews near the byte cap.
        big = "x" * 3000
        seed = self.store.create(actor="worker", idempotency_key="r-big", title="Big",
                                 description=big, scope="y" * 1000)["record"]["work_item"]
        blocked = self.store.transition(seed["id"], expected_rev=1, status="blocked", actor="worker", wait=self.wait)
        # Create many matching requests so the full state is large (eight ids).
        for attempt in range(1, 10):
            self.marker_for(self.publication.id, SHA, ("unit",), attempt=attempt, persist=True)
        page = self.store.page_open(limit=25)
        decorated = work_rows.decorate_open(page, self.store, self.config, "worker")
        by_id = {row["id"]: row for row in decorated["items"]}
        row = by_id[blocked["id"]]
        self.assertIn("ci_request_state", row)
        self.assertIn(row["ci_request_state"]["state"], {"unresolved", "unknown"})
        # Page order, cursor, totals and byte bounds are preserved.
        self.assertEqual([r["id"] for r in decorated["items"]], [r["id"] for r in page["items"]])
        self.assertEqual((decorated["total"], decorated["truncated"], decorated["overflow_count"], decorated["cursor"]),
                         (page["total"], page["truncated"], page["overflow_count"], page["cursor"]))
        for r in decorated["items"]:
            self.assertLessEqual(len(canonical(r)), MAX_ROW_BYTES)
        # Force the state to overflow a near-cap row with only a tiny preview:
        # shorten the preview first, then omit IDs while preserving the state.
        holder_row = {"description_preview": "x", "description_truncated": False,
                      "padding": "", "holder": "worker", "wait": blocked["wait"]}
        target = MAX_ROW_BYTES - 80
        holder_row["padding"] = "x" * (target - len(canonical(holder_row)))
        self.assertEqual(len(canonical(holder_row)), target)
        fitted = work_rows.decorate_open({"items": [holder_row]}, self.store, self.config, "worker")["items"][0]
        self.assertEqual(fitted["ci_request_state"], {"state": "unresolved", "request_ids": [], "truncated": True})
        self.assertTrue(fitted["description_truncated"])
        self.assertLessEqual(len(canonical(fitted)), MAX_ROW_BYTES)
