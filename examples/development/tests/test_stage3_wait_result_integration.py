"""Replay real wait observations through the declared Stage-3 result and ack queues."""
import json
import sys
import tomllib
from dataclasses import replace
from functools import partial
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[3]
with patch.object(sys, "path", [str(ROOT / "tests"), str(ROOT),
                                str(Path(__file__).resolve().parents[1]), *sys.path]):
    from support import ScriptDriver, fill_history
    from test_ci_waits import CiWaitFixture, SHA
    from test_host_records import DECLARATION as PUBLISHER_DECLARATION
    from mizu_development.work_history import history_id
    from mizu_development.work_wait_results import (
        ACK_QUEUE, QUEUE, input_generation, mirror_page, mirror_pending, process_ack,
        read_current_results, replay_wait_event, validate_resolution_result, validate_result,
    )

from mizu_development import ci_waits
from mizu_development import proposal_waits, work_wait_results
from mizu_development.work_wait_result_views import observe_project_wait_results
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.kernel import parse_queues
from mizu import delivery_settlement
from mizu.message_acks import Source
from mizu.project import Project
from mizu.runtime import Engine
from mizu_development.publication import Publication
from mizu_development.vcs_proposal_poll import poll_proposals

WORKER = "role:worker"
STAMP = "2026-01-01T00:00:00+00:00"
LATER = "2026-01-01T00:01:00+00:00"


class DeclaredWorkQueues:
    def declared_vcs_overrides(self):
        return {}

    def setUp(self):
        super().setUp()
        example = Path(__file__).resolve().parents[1]
        declarations = tomllib.loads((example / "queues.toml").read_text(encoding="utf-8"))["queues"]
        role = self.config.roles["worker"]
        self.config = replace(self.config, queues=parse_queues(declarations),
                              roles={**self.config.roles, "worker": replace(role, capabilities=("queues",))},
                              vcs={**self.config.vcs, **self.declared_vcs_overrides()})
        self.project = Project(self.config, "sample")
        self.queues = self.project.kernel_queues
        self.ctx = self.context()
        self.query = partial(self.ctx.dispatch, "queue_query")


class Stage3WaitResultIntegrationTests(DeclaredWorkQueues, CiWaitFixture):
    def declared_vcs_overrides(self):
        # Legacy poller coverage stays scoped away from queue-only fixtures.
        return {"ci_branch": "published", "poll_proposals_enabled": True,
                "observation_queue": "proposals"}

    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def enable_publisher_outcomes(self):
        from mizu_development import publisher
        from mizu.config import load

        self.file.write_text(self.file.read_text(encoding="utf-8") + PUBLISHER_DECLARATION, encoding="utf-8")
        loaded = load(self.file)
        self.config = replace(self.config, record_kinds=loaded.record_kinds)
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.queues = self.project.kernel_queues
        self.ctx = self.context()
        self.query = partial(self.ctx.dispatch, "queue_query")
        return publisher

    def wait_event(self, item):
        record = self.store.get(item["id"])
        row = self.project.kernel_queues.message(history_id(item["id"], record["rev"]), "host")
        return {**row, "record": record}

    def test_poll_producer_delivers_only_until_ack_through_the_declared_queue(self):
        # Route by declaration, independently of the writer's name or workspace.
        principal = "role:reviewer"
        queues = dict(self.config.queues)
        queues[QUEUE] = replace(queues[QUEUE], wake=(principal,), read=(principal, "host", "operator"))
        self.config = replace(self.config, queues=queues)
        self.project = Project(self.config, "sample")
        self.store, self.queues = self.project.work_items, self.project.kernel_queues
        item = self.block("poll-mirror", actor="reviewer")
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)

        rows = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        row, = rows
        event = replay_wait_event(self.project, row)
        detail = validate_result(row, event, holder=principal)
        self.assertEqual(detail["work_item"], item["id"])
        from mizu import cli
        args = cli.parser().parse_args(["work-items", "sample", "--wait-results", item["id"]])
        view = cli._execute(self.config, args)
        self.assertEqual(view["wait_event"], row["refs"][0])
        self.assertEqual([candidate["id"] for candidate in view["candidates"]], [row["id"]])
        self.assertEqual(mirror_pending(self.project, limit=10, clock=lambda: STAMP), [])
        self.assertEqual(self.queues.pending(QUEUE, principal)["count"], 1)  # exact retry, no duplicate
        shared = ci_waits.shared_store(self.store)
        source_id = ci_waits._delivery_id(item["id"], item["rev"])
        self.assertIsNone(shared._read(shared.record_name(source_id), ci_waits.RECORD_BYTES))
        self.assertEqual(self.queues.pending(QUEUE, principal)["count"], 1)

        delivery = self.role_context("reviewer", ("queues",)).dispatch("message_read", {"id": row["id"]})
        token = delivery["ack_token"]
        self.assertTrue(token)
        self.assertEqual(self.queues.pending(QUEUE, principal)["count"], 1)  # no ack: retry the result
        source = Source(QUEUE, row["id"], digest(canonical(row["body"])),
                        digest(canonical(row["refs"])), ACK_QUEUE)
        self.assertTrue(source.append(self.queues, "reviewer", token))
        self.assertEqual(self.queues.pending(QUEUE, principal)["count"], 0)
        view = observe_project_wait_results(self.project, item["id"])
        self.assertEqual(view["candidates"][0]["acknowledgement"]["status"], "live_receipt")
        self.assertEqual(mirror_pending(self.project, limit=10, clock=lambda: STAMP), [])

    def test_current_observation_mirroring_does_not_replay_long_history(self):
        blocked = self.block("long-current-observation")
        current = self.store.transition(blocked["id"], expected_rev=blocked["rev"], status="doing",
                                        actor="worker", wait=self.wait)
        # Seed ordinary history cheaply; only the current row needs the active wait.
        history = {**current, "wait": None, "blocked_since": None}
        fill_history(self.store, history, current["rev"] + 101)
        current = self.store.get(current["id"])
        current = self.store.transition(current["id"], expected_rev=current["rev"], status="doing",
                                        actor="worker", wait=self.wait,
                                        scope="observation-revision-99")
        calls = []

        def append(store, event, observation, **kwargs):
            calls.append((event["record"]["rev"], observation))
            return {"id": "current-observation-result"}, True

        with (patch.object(self.store, "_history_revisions", side_effect=AssertionError("history scan")),
              patch.object(self.store, "_iter_chain", side_effect=AssertionError("history replay")),
              patch.object(self.store, "_head_record", side_effect=AssertionError("head replay")),
              patch.object(work_wait_results, "_append_observation", side_effect=append)):
            rows = work_wait_results._append_current_observations(
                self.project, current, ({"kind": "test-observation"},),
                receipt_lookup=lambda _key: None, clock=lambda: STAMP, limit=1, on_error=None)
        self.assertEqual(rows, [{"id": "current-observation-result"}])
        self.assertEqual(calls, [(current["rev"], {"kind": "test-observation"})])

    def test_mirror_page_uses_validated_records_without_per_wait_current_view_reload(self):
        self.block("mirror-page-current-first")
        self.block("mirror-page-current-second")
        with (patch.object(self.store, "current", side_effect=AssertionError("current view reload")),
              patch.object(work_wait_results, "_mirror_direct_waits", return_value=[])):
            page = mirror_page(self.project, limit=10, clock=lambda: STAMP)
        self.assertTrue(page["ready"])
        self.assertTrue(page["done"])
        self.assertEqual(page["rows"], [])

    def test_stale_index_candidate_cannot_append_for_a_superseded_wait(self):
        item = self.block("stale-index-candidate")
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        candidate = self.store.get(item["id"])
        self.store.transition(item["id"], expected_rev=item["rev"], status="open", actor="worker",
                              reason="The wait was superseded before result production")
        with patch("mizu_development.work_wait_results._direct_wait_items", return_value=[candidate]):
            self.assertEqual(mirror_pending(self.project, limit=10, clock=lambda: STAMP), [])
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 0)

    def test_complete_run_inventory_missing_check_is_mirrored_as_a_terminal_result(self):
        item = self.block("exact-empty-inventory")
        repository = "e" * 64
        self.config.vcs.update(ci_branch="published")
        self.project.settings["vcs"] = {"lineage_target": {
            "repository": repository, "remote": "origin", "target_ref": "refs/heads/main", "version": 1}}
        run = {"run_id": "run-1", "sha": SHA, "status": "completed", "conclusion": "success"}
        response = {"branch": "published", "sha": SHA, "complete": True,
                    "checks": [{"check": "unit", "sha": SHA, "state": "success", "run": "run-1"}],
                    "runs": [run],
                    "ci_inventory": {"repository": repository, "branch": "published",
                                     "sha": SHA, "complete": True, "run_count": 1}}
        polled, reader = self.poll(reader=Mock(return_value=response))
        self.assertTrue(polled["ok"], polled)
        self.assertEqual(polled["observed"], 1, polled)
        reader.assert_called_once()

        row, = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        event = replay_wait_event(self.project, row)
        detail = validate_result(row, event, holder=WORKER)
        self.assertEqual(detail["work_item"], item["id"])
        self.assertEqual(detail["conclusion"], "failure")
        self.assertEqual({check["check"]: check["state"] for check in detail["checks"]},
                         {"unit": "success", "lint": "missing"})
        missing, = [check for check in detail["checks"] if check["check"] == "lint"]
        self.assertTrue(missing["terminal"])
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 1)

    def test_broken_ci_source_does_not_hide_an_independent_proposal_result(self):
        self.block("ci-source-error")
        proposal = {"id": "forge:owner/repo#2", "state": "open", "draft": False,
                    "head": {"repo": "owner/repo", "ref": "refs/heads/published", "sha": SHA},
                    "base": {"repo": "owner/repo", "ref": "refs/heads/main", "sha": "d" * 40}}
        reader = Mock(side_effect=[{"proposals": [proposal], "complete": True},
                                   {"proposals": [{**proposal, "state": "merged"}], "complete": True}])
        poll_proposals(self.config, self.project, self.state, now=1000, interval=15, reader=reader)
        self.block(wait={"kind": "proposal_merged", "publication_id": self.receipt["publication_id"],
                         "proposal_id": proposal["id"]})
        poll_proposals(self.config, self.project, self.state, now=1030, interval=15, reader=reader)

        errors = []
        with patch.object(ci_waits, "_evidence", side_effect=Denied("unavailable")):
            rows = mirror_pending(self.project, on_error=lambda: errors.append("failed"),
                                  clock=lambda: STAMP)
        self.assertEqual([row["body"]["kind"] for row in rows], ["proposal_merged"])
        self.assertEqual(errors, ["failed"])

    def test_worker_runtime_wakes_on_queue_result_and_finish_ack_stops_replay(self):
        item = self.block("runtime-queue-result")
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        row, = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        native_wait = replay_wait_event(self.project, row)
        detail = validate_result(row, native_wait, holder=WORKER)
        self.assertEqual(detail["work_item"], item["id"])

        ready = self.store.create(actor="worker", idempotency_key="queue-adjacent-ready",
                                  title="Other ready work")["record"]["work_item"]
        worker = replace(self.config.roles["worker"], capabilities=("queues", "work_items_read", "finish"),
                         on_change=False, event_wakes=("queue",))
        self.config = replace(self.config, roles={**self.config.roles, "worker": worker})
        self.project.config = self.config
        engine = Engine(self.config)
        state = engine._dispatch_state(self.project, "worker", worker,
                                       event_trigger=True, prepare=False)
        self.assertNotIn("skip", state)
        self.assertEqual(state["wait_events"], [])  # worker has no legacy shared-result route

        def consume(context, prompt, *_):
            ready_items = json.loads(prompt)["ready_work"]["items"]
            self.assertIn(ready["id"], [candidate["id"] for candidate in ready_items])
            received = context.handle("queue_read", {"queue": QUEUE, "limit": 10})
            message, = received["messages"]
            self.assertEqual(message["id"], row["id"])
            self.assertEqual(message["body"], row["body"])
            self.assertTrue(message["ack_token"])
            context.handle("finish", {
                "outcome": "continue", "summary": "Handled the exact receipt-backed result",
                "state": "Now: the CI result was read and acknowledged.\nNext: Continue the work",
                "next_step": "Continue the receipt-backed work",
                "ack_events": [message["ack_token"]],
            })

        engine.driver = ScriptDriver(consume)
        result = engine.run(self.project, "worker", event_trigger=True)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 0)
        self.assertIn("removed", self.queues.message(row["id"], "host"))
        self.assertEqual(self.store.get(item["id"]), item)  # acknowledgement is not resolution
        self.assertEqual(self.store.get(ready["id"]), ready)
        self.assertEqual(mirror_pending(self.project, limit=10, clock=lambda: STAMP), [])
        after_ack = engine._dispatch_state(self.project, "worker", worker,
                                           event_trigger=True, prepare=False)
        self.assertEqual(after_ack["skip"]["skipped"], "no-event")

    def test_worker_opens_native_wait_after_reading_exact_queue_result(self):
        item = self.block("runtime-resolve-queue-result")
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        row, = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        self.assertEqual(row["body"]["work_item"], item["id"])
        self.assertEqual(row["body"]["wait_rev"], item["rev"])

        ready = self.store.create(actor="worker", idempotency_key="resolve-adjacent-ready",
                                  title="Other ready work")["record"]["work_item"]
        worker = replace(self.config.roles["worker"],
                         capabilities=("queues", "work_items_read", "work_items_transition", "finish"),
                         on_change=False, event_wakes=("queue",))
        self.config = replace(self.config, roles={**self.config.roles, "worker": worker})
        self.project.config = self.config
        engine = Engine(self.config)

        def resolve(context, prompt, *_):
            ready_items = json.loads(prompt)["ready_work"]["items"]
            self.assertIn(ready["id"], [candidate["id"] for candidate in ready_items])
            message, = context.handle("queue_read", {"queue": QUEUE, "limit": 10})["messages"]
            self.assertEqual(message["id"], row["id"])
            self.assertEqual(message["body"], row["body"])
            target_id = message["body"]["work_item"]
            self.assertEqual(target_id, item["id"])
            self.assertEqual(message["body"]["wait_rev"], item["rev"])
            current = context.handle("work_items_read", {"id": target_id})["item"]
            self.assertEqual(current["rev"], message["body"]["wait_rev"])
            self.assertEqual(current["wait"], item["wait"])
            opened = context.handle("work_items_transition", {
                "id": target_id, "expected_rev": current["rev"], "status": "open",
                "reason": "The exact CI observation arrived; review it and continue the work.",
            })
            self.assertEqual(opened["status"], "open")
            self.assertIsNone(opened["wait"])
            context.handle("finish", {
                "outcome": "continue", "summary": "Acted on the exact CI result",
                "state": "Now: the CI wait is open for review.\nNext: Continue the work",
                "next_step": "Review the CI result and continue the work",
                "ack_events": [message["ack_token"]],
            })

        engine.driver = ScriptDriver(resolve)
        result = engine.run(self.project, "worker", event_trigger=True)
        self.assertEqual(result["status"], "completed")
        opened = self.store.get(item["id"])
        self.assertEqual((opened["status"], opened["wait"], opened["reason"]),
                         ("open", None,
                          "The exact CI observation arrived; review it and continue the work."))
        self.assertEqual(self.store.get(ready["id"]), ready)
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 0)
        self.assertIn("removed", self.queues.message(row["id"], "host"))
        self.assertEqual(mirror_pending(self.project, limit=10, clock=lambda: STAMP), [])

    def test_pending_publication_notices_do_not_consume_the_production_limit(self):
        snapshot = self.project.snapshots.get()
        wait = {"kind": "publication_ci", "snapshot_id": snapshot["id"],
                "checks": self.wait["checks"]}
        for index in range(4):
            self.block(f"notice-limit-{index}", wait=wait)
        Publication.record_external(
            self.project.root, branch="published", published_sha=SHA, approval="test",
            code_digest=snapshot["code_digest"], snapshot_id=snapshot["id"],
            snapshots=self.project.snapshots, projection=public_source_identity(snapshot["files"]),
        )
        ordered = list(self.store.receipt_wait_items(wait_kinds=("publication_ci",)))
        self.assertEqual(len(ordered), 4)

        cursor = None
        first_rows = []
        for _ in range(10):
            previous = cursor
            page = mirror_page(self.project, limit=3, cursor=cursor, clock=lambda: STAMP)
            if page["ready"]:
                first_rows.extend(page["rows"])
            cursor = page["next_cursor"]
            if page["done"] or (len(first_rows) >= 3 and cursor != previous):
                break
        self.assertEqual([row["body"]["work_item"] for row in first_rows[:3]],
                         [item["id"] for item in ordered[:3]])
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 3)

        later_rows = []
        for _ in range(10):
            previous = cursor
            page = mirror_page(self.project, limit=3, cursor=cursor, clock=lambda: STAMP)
            if page["ready"]:
                later_rows.extend(page["rows"])
            cursor = page["next_cursor"]
            if later_rows or page["done"] or cursor == previous:
                break
        later_row, = later_rows
        self.assertEqual(later_row["body"]["work_item"], ordered[3]["id"])
        detail = validate_result(later_row, replay_wait_event(self.project, later_row), holder=WORKER)
        self.assertEqual(detail["kind"], "publication_recorded")
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 4)

    def test_worker_runtime_wakes_on_receipt_notice_with_ready_work(self):
        snapshot = self.project.snapshots.get()
        wait = {"kind": "publication_ci", "snapshot_id": snapshot["id"],
                "checks": self.wait["checks"]}
        item = self.block("runtime-queue-notice", wait=wait)
        ready = self.store.create(actor="worker", idempotency_key="notice-adjacent-ready",
                                  title="Other ready work")["record"]["work_item"]
        Publication.record_external(
            self.project.root, branch="published", published_sha=SHA, approval="test",
            code_digest=snapshot["code_digest"], snapshot_id=snapshot["id"],
            snapshots=self.project.snapshots, projection=public_source_identity(snapshot["files"]),
        )
        row, = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        detail = validate_result(row, replay_wait_event(self.project, row), holder=WORKER)
        self.assertEqual(detail["kind"], "publication_recorded")
        shared = ci_waits.shared_store(self.store)
        notice_id = ci_waits._delivery_id(item["id"], item["rev"]) + ":publication-delivered-v1"
        self.assertIsNone(shared._read(shared.record_name(notice_id), ci_waits.RECORD_BYTES))

        worker = replace(self.config.roles["worker"],
                         capabilities=("queues", "work_items_read", "finish"),
                         on_change=False, event_wakes=("queue",))
        self.config = replace(self.config, roles={**self.config.roles, "worker": worker})
        self.project.config = self.config
        engine = Engine(self.config)

        def consume(context, prompt, *_):
            ready_items = json.loads(prompt)["ready_work"]["items"]
            self.assertIn(ready["id"], [candidate["id"] for candidate in ready_items])
            messages = context.handle("queue_read", {"queue": QUEUE, "limit": 10})["messages"]
            message, = messages
            self.assertEqual(message["id"], row["id"])
            self.assertEqual(message["body"]["kind"], "publication_recorded")
            context.handle("finish", {
                "outcome": "continue", "summary": "Handled the publication notice",
                "state": "Now: the notice was acknowledged.\nNext: Continue ready work",
                "next_step": "Continue the ready work",
                "ack_events": [message["ack_token"]],
            })

        engine.driver = ScriptDriver(consume)
        result = engine.run(self.project, "worker", event_trigger=True)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 0)
        self.assertEqual(self.store.get(item["id"]), item)  # notice is not wait resolution
        self.assertEqual(self.store.get(ready["id"]), ready)
        self.assertEqual(mirror_pending(self.project, limit=10, clock=lambda: STAMP), [])

    def test_declared_publisher_outcome_is_projected_as_a_queue_result(self):
        publisher = self.enable_publisher_outcomes()
        snapshot = self.project.snapshots.get()
        wait = {"kind": "publication_ci", "snapshot_id": snapshot["id"],
                "checks": self.wait["checks"]}
        item = self.block("publisher-outcome", wait=wait)
        outcome = {"outcome": "refused", "reason": "Approval refused"}
        source = publisher.write_publisher(
            self.project, kind="publisher.outcome",
            subject={"snapshot_id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            payload=outcome)

        row, = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        self.assertEqual(row["body"]["kind"], "publication_outcome")
        detail = validate_result(row, replay_wait_event(self.project, row), holder=WORKER)
        self.assertEqual(detail["kind"], "publication_outcome")
        self.assertEqual(detail["source_digest"], source["record_digest"])
        self.assertEqual(detail["outcome"], outcome)
        self.assertEqual(detail["source_record"], source["record"]["id"])
        event = replay_wait_event(self.project, row)
        validate_resolution_result(
            row, event, holder=WORKER, wait_kind="publication_ci",
            bundle={"wait_rev": row["body"]["wait_rev"],
                    "wait_digest": row["body"]["wait_digest"],
                    "evidence": {"result_id": row["id"], "observed_at": row["body"]["observed_at"],
                                 "detail": detail}},
            resolution_at=LATER)
        view = observe_project_wait_results(self.project, item["id"])
        self.assertEqual(view["candidates"][0]["kind"], "publication_outcome")
        self.assertEqual(view["candidates"][0]["detail"]["outcome"], outcome)

    def test_successful_finish_ack_removes_result_and_ack_receipt(self):
        item = self.block("settled-result")
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        row, = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        event = replay_wait_event(self.project, row)

        delivered = self.ctx.dispatch("message_read", {"id": row["id"]})
        token = delivered["ack_token"]
        finish = {"ack_events": [token]}
        delivery_settlement.begin(self.ctx, finish)
        delivery_settlement.finalized(self.ctx)
        self.ctx.closed = True
        # Removing the workflow cannot turn recovery into a generic append.
        ordinary = {q: d for q, d in self.config.queues.items() if q != "work_history"}
        with patch.object(self.project, "config", replace(self.config, queues=ordinary)):
            with self.assertRaisesRegex(Denied, "route changed"):
                delivery_settlement.closed(self.ctx)
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 1)
        delivery_settlement.cleanup(self.project, self.ctx.run_dir.name)

        result = self.queues.message(row["id"], "host")
        ack = self.queues.message(token[:32], "host")
        self.assertIn("removed", result)
        self.assertIn("removed", ack)
        source = Source(QUEUE, row["id"], digest(canonical(row["body"])),
                        digest(canonical(row["refs"])), ACK_QUEUE)
        self.assertEqual(process_ack(
            self.queues, token[:32], wait_event_lookup=lambda _: None, source=source), "recovered")
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 0)
        self.assertEqual(event["id"], row["refs"][0])
        self.assertEqual(event["queue"], "work_history")

    def test_receipt_pinned_ci_and_publication_notice_and_result(self):
        pinned = self.block("pinned")
        snapshot = self.project.snapshots.get()
        publication = self.block("publication", wait={"kind": "publication_ci", "snapshot_id": snapshot["id"],
                                                     "checks": self.wait["checks"]})
        # Seed a local receipt for a fictional external publication; no VCS write.
        receipt = Publication.record_external(
            self.project.root, branch="published", published_sha=SHA, approval="test",
            code_digest=snapshot["code_digest"], snapshot_id=snapshot["id"], snapshots=self.project.snapshots,
            projection=public_source_identity(snapshot["files"]),
        )
        checks = self.rows("failure")
        extra = {"check": "other", "sha": SHA, "state": "success", "run": "run-other"}
        polled, reader = self.poll([extra, *checks])
        self.assertTrue(polled["ok"], polled)
        reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        rows = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        by_key = {(row["body"]["work_item"], row["body"]["kind"]): row for row in rows}
        self.assertEqual(set(by_key), {(pinned["id"], "ci"),
                                       (publication["id"], "ci"),
                                       (publication["id"], "publication_recorded")})
        details = {}
        for key, row in by_key.items():
            event = replay_wait_event(self.project, row)
            details[key] = validate_result(row, event, holder=WORKER)
            self.assertEqual(details[key]["kind"], row["body"]["kind"])
        pinned_row = by_key[(pinned["id"], "ci")]
        ci_row = by_key[(publication["id"], "ci")]
        notice_row = by_key[(publication["id"], "publication_recorded")]
        self.assertEqual(details[(pinned["id"], "ci")]["publication_id"], self.receipt["publication_id"])
        publication_detail = details[(publication["id"], "ci")]
        self.assertEqual({key: publication_detail[key] for key in (
            "publication_id", "branch", "sha", "snapshot_id", "code_digest", "snapshot_relation",
            "conclusion")}, {
            "publication_id": receipt["publication_id"], "branch": "published", "sha": SHA,
            "snapshot_id": snapshot["id"], "code_digest": snapshot["code_digest"],
            "snapshot_relation": "exact", "conclusion": "failure",
        })
        self.assertEqual(sorted(publication_detail["checks"], key=lambda row: row["check"]),
                         sorted(checks, key=lambda row: row["check"]))
        notice_detail = details[(publication["id"], "publication_recorded")]
        self.assertEqual((notice_detail["publication_id"], notice_detail["branch"], notice_detail["sha"]),
                         (receipt["publication_id"], "published", SHA))
        for row, detail, wait_kind in ((pinned_row, details[(pinned["id"], "ci")], "ci"),
                                       (ci_row, publication_detail, "publication_ci")):
            event = replay_wait_event(self.project, row)
            validate_resolution_result(
                row, event, holder=WORKER, wait_kind=wait_kind,
                bundle={"wait_rev": row["body"]["wait_rev"], "wait_digest": row["body"]["wait_digest"],
                        "evidence": {"result_id": row["id"], "observed_at": row["body"]["observed_at"],
                                     "detail": detail}},
                resolution_at=LATER)
        notice_event = replay_wait_event(self.project, notice_row)
        with self.assertRaisesRegex(ValueError, "deterministic id does not match"):
            validate_resolution_result(
                notice_row, notice_event, holder=WORKER, wait_kind="publication_ci",
                bundle={"wait_rev": notice_row["body"]["wait_rev"],
                        "wait_digest": notice_row["body"]["wait_digest"],
                        "evidence": {"result_id": notice_row["id"],
                                     "observed_at": notice_row["body"]["observed_at"],
                                     "detail": notice_detail}},
                resolution_at=LATER)
        shared = ci_waits.shared_store(self.store)
        for item_id, revision in ((pinned["id"], pinned["rev"]),
                                  (publication["id"], publication["rev"])):
            source_id = ci_waits._delivery_id(item_id, revision)
            self.assertIsNone(shared._read(shared.record_name(source_id), ci_waits.RECORD_BYTES))

    def test_merged_proposal_result(self):
        row = {"id": "forge:owner/repo#1", "state": "open", "draft": False,
               "head": {"repo": "owner/repo", "ref": "refs/heads/published", "sha": SHA},
               "base": {"repo": "owner/repo", "ref": "refs/heads/main", "sha": "d" * 40}}
        reader = Mock(side_effect=[{"proposals": [row], "complete": True},
                                   {"proposals": [{**row, "state": "merged"}], "complete": True},
                                   {"proposals": [{**row, "state": "merged",
                                                    "head": {**row["head"], "sha": "e" * 40}}],
                                    "complete": True},
                                   {"proposals": [], "complete": True}])

        def poll(now):
            result = poll_proposals(self.config, self.project, self.state, now=now, interval=15, reader=reader)
            self.assertTrue(result["ok"], result)

        poll(1000)  # the open observation supplies the endpoints at registration
        item = self.block(wait={"kind": "proposal_merged", "publication_id": self.receipt["publication_id"],
                                "proposal_id": row["id"]})
        poll(1030)
        poll(1060)  # changed endpoints cannot replace the wait's exact merge fact
        poll(1090)  # a later complete inventory omits the proposal entirely
        errors = []
        with patch("mizu_development.work_wait_results._append_observation",
                   side_effect=OSError("result queue unavailable")):
            self.assertEqual(mirror_pending(
                self.project, limit=10, on_error=lambda: errors.append("failed"),
                clock=lambda: STAMP), [])
        self.assertEqual(errors, ["failed"])
        self.assertIsNotNone(proposal_waits.evidence(self.store, item))

        result_row, = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        self.assertEqual(result_row["body"]["kind"], "proposal_merged")
        self.assertEqual(mirror_pending(self.project, limit=10, clock=lambda: STAMP), [])
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 1)
        event = replay_wait_event(self.project, result_row)
        detail = validate_result(result_row, event, holder=WORKER)
        expected_wait = {"kind": "proposal_merged", "publication_id": self.receipt["publication_id"],
                         "proposal_id": row["id"], "head": row["head"], "base": row["base"]}
        self.assertEqual(event["record"]["wait"], expected_wait)
        self.assertEqual({key: detail[key] for key in ("kind", "state", "wait", "trust")},
                         {"kind": "proposal_merged", "state": "merged", "wait": expected_wait,
                          "trust": "external-untrusted"})
        validate_resolution_result(
            result_row, event, holder=WORKER, wait_kind="proposal_merged",
            bundle={"wait_rev": result_row["body"]["wait_rev"],
                    "wait_digest": result_row["body"]["wait_digest"],
                    "evidence": {"result_id": result_row["id"],
                                 "observed_at": result_row["body"]["observed_at"], "detail": detail}},
            resolution_at=LATER)
        self.assertIsNone(proposal_waits.evidence(self.store, item))
        self.assertEqual(proposal_waits.delivery(self.store, "worker"), ([], ()))
        self.assertEqual(item["wait"], expected_wait)

        delivered = self.ctx.dispatch("message_read", {"id": result_row["id"]})
        delivery_settlement.begin(self.ctx, {"ack_events": [delivered["ack_token"]]})
        delivery_settlement.finalized(self.ctx)
        self.ctx.closed = True
        delivery_settlement.closed(self.ctx)
        self.assertIn("removed", self.queues.message(result_row["id"], "host"))

        generation = input_generation(self.project)
        repeat_reader = Mock(return_value={"proposals": [{**row, "state": "merged"}],
                                           "complete": True})
        repeated = poll_proposals(self.config, self.project, self.state, now=1120,
                                  interval=15, reader=repeat_reader)
        self.assertTrue(repeated["ok"], repeated)
        self.assertIsNone(proposal_waits.evidence(self.store, item))
        self.assertEqual(input_generation(self.project), generation)

    def merged_worker_wait(self):
        row = {"id": "forge:owner/repo#3", "state": "open", "draft": False,
               "head": {"repo": "owner/repo", "ref": "refs/heads/published", "sha": SHA},
               "base": {"repo": "owner/repo", "ref": "refs/heads/main", "sha": "d" * 40}}
        reader = Mock(side_effect=[{"proposals": [row], "complete": True},
                                   {"proposals": [{**row, "state": "merged"}], "complete": True}])
        poll_proposals(self.config, self.project, self.state, now=1000, interval=15, reader=reader)
        item = self.block(wait={"kind": "proposal_merged", "publication_id": self.receipt["publication_id"],
                                "proposal_id": row["id"]})
        poll_proposals(self.config, self.project, self.state, now=1030, interval=15, reader=reader)
        self.assertIsNotNone(proposal_waits.evidence(self.store, item))
        return item

    def test_superseded_worker_source_cleanup_failure_is_retryable(self):
        item = self.merged_worker_wait()
        shared = proposal_waits.shared_store(self.store)
        envelope, _ = proposal_waits.evidence(self.store, item)
        source = shared.root / shared.record_name(envelope["id"])
        unlink = Path.unlink

        def fail_cleanup(path, *args, **kwargs):
            if path == source:
                raise OSError("injected source cleanup failure")
            return unlink(path, *args, **kwargs)

        def supersede():
            return self.store.transition(item["id"], expected_rev=item["rev"], status="open",
                                         actor="worker", reason="proposal wait superseded")

        # The transition is already durable when retirement runs. Its caller
        # must see success even if removing the superseded evidence fails.
        with patch.object(Path, "unlink", fail_cleanup):
            opened = supersede()
        self.assertEqual(opened["status"], "open")
        self.assertIsNotNone(proposal_waits.evidence(self.store, item))
        with self.assertRaises(Denied):
            supersede()
        self.assertEqual(self.store.get(item["id"]), opened)
        self.assertIsNone(proposal_waits.evidence(self.store, item))

    def test_superseded_worker_proposal_source_is_retired(self):
        item = self.merged_worker_wait()
        self.store.transition(item["id"], expected_rev=item["rev"], status="open",
                              actor="worker", reason="proposal wait superseded")
        self.assertIsNone(proposal_waits.evidence(self.store, item))


if __name__ == "__main__":
    unittest.main()
