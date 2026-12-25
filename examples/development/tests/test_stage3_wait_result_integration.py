"""Replay real wait observations through the declared Stage-3 result and ack queues."""
import json
import sys
import tomllib
from dataclasses import asdict, replace
from functools import partial
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[3]
with patch.object(sys, "path", [str(ROOT / "tests"), str(ROOT),
                                str(Path(__file__).resolve().parents[1]), *sys.path]):
    from support import ScriptDriver
    from test_ci_waits import CiWaitFixture, SHA
    from test_host_records import DECLARATION as PUBLISHER_DECLARATION
    from mizu_development.work_history import history_id
    from mizu_development.work_wait_results import (
        ACK_QUEUE, QUEUE, mirror_native_observation, mirror_pending, process_ack,
        read_current_results, replay_wait_event, validate_resolution_result, validate_result,
    )

from mizu_development import ci_waits
from mizu_development import proposal_waits
from mizu_development.work_wait_result_views import observe_project_wait_results
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.kernel import parse_queues
from mizu import delivery_settlement
from mizu.message_acks import Source
from mizu.project import Project
from mizu.runtime import Engine
from mizu.publication import Publication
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
        from mizu import host_records
        from mizu.config import load

        self.file.write_text(self.file.read_text(encoding="utf-8") + PUBLISHER_DECLARATION, encoding="utf-8")
        loaded = load(self.file)
        self.config = replace(self.config, record_kinds=loaded.record_kinds)
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.queues = self.project.kernel_queues
        self.ctx = self.context()
        self.query = partial(self.ctx.dispatch, "queue_query")
        return host_records

    def mirror(self, observation, shared, manifest):
        return mirror_native_observation(
            self.project, observation, source_store=shared, manifest=manifest,
            receipt_lookup=partial(Publication.read_receipt, self.project.root), clock=lambda: STAMP,
        )

    def wait_event(self, item):
        record = self.store.get(item["id"])
        row = self.project.kernel_queues.message(history_id(item["id"], record["rev"]), "host")
        return {**row, "record": record}

    def test_poll_producer_delivers_only_until_ack_through_the_declared_queue(self):
        item = self.block("poll-mirror")
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)

        rows = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        row, = rows
        event = replay_wait_event(self.project, row)
        detail = validate_result(row, event, holder=WORKER)
        self.assertEqual(detail["work_item"], item["id"])
        view = observe_project_wait_results(self.project, item["id"])
        self.assertEqual(view["wait_event"], row["refs"][0])
        self.assertEqual([candidate["id"] for candidate in view["candidates"]], [row["id"]])
        self.assertEqual(ci_waits.delivery(self.store, "worker"), ([], ()))
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 1)

        delivery = self.ctx.dispatch("message_read", {"id": row["id"]})
        token = delivery["ack_token"]
        self.assertTrue(token)
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 1)  # no ack: retry the result
        source = Source(QUEUE, row["id"], digest(canonical(row["body"])),
                        digest(canonical(row["refs"])), ACK_QUEUE)
        self.assertTrue(source.append(self.queues, "worker", token))
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 0)
        view = observe_project_wait_results(self.project, item["id"])
        self.assertEqual(view["candidates"][0]["acknowledgement"]["status"], "live_receipt")
        self.assertEqual(mirror_pending(self.project, limit=10, clock=lambda: STAMP), [])

    def test_complete_run_inventory_missing_check_is_mirrored_as_a_terminal_result(self):
        item = self.block("exact-empty-inventory")
        repository = "e" * 64
        self.config.vcs.update(ci_branch="published")
        self.project.lineage_target = {"repository": repository, "remote": "origin",
                                       "target_ref": "refs/heads/main", "version": 1}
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

    def test_mirror_reports_source_failures_and_continues_other_producer(self):
        errors = []
        with (patch.object(ci_waits, "delivery", side_effect=Denied("unavailable")),
              patch.object(proposal_waits, "delivery", return_value=([], ()))):
            self.assertEqual(mirror_pending(self.project, on_error=lambda: errors.append("failed")), [])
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

        first_rows = mirror_pending(self.project, limit=3, clock=lambda: STAMP)
        self.assertEqual([row["body"]["work_item"] for row in first_rows],
                         [item["id"] for item in ordered[:3]])
        self.assertEqual(self.queues.pending(QUEUE, WORKER)["count"], 3)

        later_row, = mirror_pending(self.project, limit=2, clock=lambda: STAMP)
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
        host_records = self.enable_publisher_outcomes()
        snapshot = self.project.snapshots.get()
        wait = {"kind": "publication_ci", "snapshot_id": snapshot["id"],
                "checks": self.wait["checks"]}
        item = self.block("publisher-outcome", wait=wait)
        outcome = {"outcome": "refused", "reason": "Approval refused"}
        source = host_records.write_publisher(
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
        delivery_settlement.closed(self.ctx)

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

    def test_mirror_drains_one_source_at_a_time_without_acking_the_declared_result(self):
        items = [self.block(key) for key in ("first", "second")]
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        shared = ci_waits.shared_store(self.store)
        page = partial(ci_waits.delivery, self.store, "worker", limit=1)
        observations, manifest = page()
        first, = observations
        self.assertEqual(page(), (observations, manifest))  # an unacknowledged head hides the next source

        delivered_before = self.ctx.message_acks.delivered.copy()
        row = self.mirror(first, shared, manifest)
        self.assertTrue(shared.received("worker", first["record_id"], first["record_digest"]))
        observations, manifest = page()
        second, = observations
        self.assertCountEqual([first["work_item"], second["work_item"]], [item["id"] for item in items])
        self.mirror(second, shared, manifest)
        self.assertEqual(page(), ([], ()))

        self.assertEqual(self.ctx.message_acks.delivered, delivered_before)
        self.assertFalse(self.queues.delivered(QUEUE, row["seq"], WORKER))
        self.assertEqual(self.queues.message(row["id"], "host"), row)
        message = self.ctx.dispatch("message_read", {"id": row["id"]})
        self.assertTrue(self.queues.delivered(QUEUE, row["seq"], WORKER))
        token = message["ack_token"]
        self.assertNotEqual(token, first["ack_token"])
        binding = Source(QUEUE, row["id"], digest(canonical(row["body"])),
                         digest(canonical(row["refs"])), ACK_QUEUE)
        self.assertEqual(self.ctx.message_acks.selected({"ack_events": [first["ack_token"], token]}),
                         [asdict(binding)])
        self.assertEqual(self.queues.read(ACK_QUEUE, "host", cursor=0)["messages"], [])
        for item in items:
            self.assertEqual(self.store.get(item["id"]), item)

    def test_mirror_retries_source_ack_from_live_result_or_tombstone(self):
        items = (self.block("live-retry"), self.block("removed-retry"))
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        shared = ci_waits.shared_store(self.store)
        page = partial(ci_waits.delivery, self.store, "worker")
        wake = self.queues.root / "wake" / "worker"
        for removed in (False, True):
            with self.subTest(removed=removed):
                observations, manifest = page()
                self.assertEqual(len(observations), 1 if removed else 2)
                observation = observations[0]
                with patch.object(shared, "acknowledge", side_effect=OSError("source receipt unavailable")) as ack:
                    with self.assertRaisesRegex(OSError, "source receipt unavailable"):
                        self.mirror(observation, shared, manifest)
                ack.assert_called_once_with("worker", [asdict(manifest[0])], manifest=manifest)
                rows = [row for row in self.queues.read(QUEUE, "host", cursor=0)["messages"]
                        if "body" in row and row["body"]["detail"] == canonical(observation).decode()]
                self.assertEqual(len(rows), 1)
                expected = rows[0]
                if removed:
                    self.queues.remove(expected["id"], "host")
                    expected = self.queues.message(expected["id"], "host")
                self.assertEqual("removed" in expected, removed)
                self.assertEqual(page(), (observations, manifest))

                wake.unlink(missing_ok=True)
                self.assertEqual(self.mirror(observation, shared, manifest), expected)
                self.assertEqual(self.mirror(observation, shared, manifest), expected)  # already acked
                self.assertTrue(shared.received("worker", observation["record_id"], observation["record_digest"]))
                self.assertFalse(wake.exists())
        self.assertEqual(page(), ([], ()))

    def test_mirror_requires_exact_source_evidence_and_manifest(self):
        item = self.block("invalid-mirror")
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        shared = ci_waits.shared_store(self.store)
        observations, manifest = ci_waits.delivery(self.store, "worker")
        observation, = observations
        wake = self.queues.root / "wake" / "worker"
        wake.unlink(missing_ok=True)
        with self.assertRaisesRegex(ValueError, "not in the frozen"):
            self.mirror(observation, shared, ())
        with self.assertRaisesRegex(ValueError, "immutable source record"):
            self.mirror({**observation, "conclusion": "failure"}, shared, manifest)
        with self.assertRaisesRegex(ValueError, "exact publication receipt"):
            mirror_native_observation(
                self.project, observation, source_store=shared, manifest=manifest,
                receipt_lookup=lambda _: None, clock=lambda: STAMP)
        self.assertEqual(ci_waits.delivery(self.store, "worker"), (observations, manifest))
        self.assertFalse(wake.exists())
        event = self.wait_event(item)
        self.assertEqual(read_current_results(
            self.query, lambda mid: self.ctx.dispatch("message_read", {"id": mid}),
            event, holder=WORKER), [])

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
        observations, _ = ci_waits.delivery(self.store, "worker")
        self.assertCountEqual([(event["work_item"], event["kind"], event["publication_id"])
                               for event in observations],
                              [(pinned["id"], "ci", self.receipt["publication_id"]),
                               (publication["id"], "ci", receipt["publication_id"]),
                               (publication["id"], "publication_recorded", receipt["publication_id"])])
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
        self.assertEqual(ci_waits.delivery(self.store, "worker"), ([], ()))

    def test_merged_proposal_result(self):
        row = {"id": "forge:owner/repo#1", "state": "open", "draft": False,
               "head": {"repo": "owner/repo", "ref": "refs/heads/published", "sha": SHA},
               "base": {"repo": "owner/repo", "ref": "refs/heads/main", "sha": "d" * 40}}
        reader = Mock(side_effect=[{"proposals": [row], "complete": True},
                                   {"proposals": [{**row, "state": "merged"}], "complete": True}])

        def poll(now):
            result = poll_proposals(self.config, self.project, self.state, now=now, interval=15, reader=reader)
            self.assertTrue(result["ok"], result)

        poll(1000)  # the open observation supplies the endpoints at registration
        item = self.block(wait={"kind": "proposal_merged", "publication_id": self.receipt["publication_id"],
                                "proposal_id": row["id"]})
        poll(1030)
        result_row, = mirror_pending(self.project, limit=10, clock=lambda: STAMP)
        self.assertEqual(result_row["body"]["kind"], "proposal_merged")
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
        self.assertEqual(proposal_waits.delivery(self.store, "worker"), ([], ()))
        self.assertEqual(item["wait"], expected_wait)


if __name__ == "__main__":
    unittest.main()
