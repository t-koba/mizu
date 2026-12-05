"""Replay real wait observations through the declared Stage-3 result and ack queues."""
from dataclasses import asdict, replace
from functools import partial
from pathlib import Path
import sys
import tomllib
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[3]
with patch.object(sys, "path", [str(ROOT / "tests"), str(ROOT), *sys.path]):
    from test_ci_waits import CiWaitFixture, SHA
    from examples.development.work_wait_results import (
        ACK_QUEUE, QUEUE, append_current_observation, process_ack, read_current_results,
    )

from mizu import ci_waits, proposal_waits
from mizu.distribution import public_source_identity
from mizu.fs import canonical, digest
from mizu.kernel import parse_queues
from mizu.message_acks import Source
from mizu.project import Project
from mizu.publication import Publication
from mizu.vcs_proposal_poll import poll_proposals

WORKER = "role:worker"


class Stage3WaitResultIntegrationTests(CiWaitFixture):
    def setUp(self):
        super().setUp()
        example = Path(__file__).resolve().parents[1]
        with patch.object(sys, "path", [str(example), *sys.path]):
            from examples.development.work_view import project_thread
        declarations = tomllib.loads((example / "queues.toml").read_text(encoding="utf-8"))["queues"]
        role = self.config.roles["worker"]
        self.config = replace(self.config, queues=parse_queues(declarations),
                              roles={**self.config.roles, "worker": replace(role, capabilities=("queues",))},
                              vcs={**self.config.vcs, "ci_branch": "published",
                                   "poll_proposals_enabled": True, "observation_queue": "proposals"})
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.queues = self.project.kernel_queues
        self.ctx = self.context()
        self.query = partial(self.ctx.dispatch, "queue_query")
        self.schema = declarations["work"]["schema"]
        self.thread = partial(project_thread, self.query, schema=self.schema)

    def declare_wait(self, item, wait=None):
        body = {"item": item["id"], "title": item["title"]}
        wait = item["wait"] if wait is None else wait
        seed = self.queues.append("work", {**body, "kind": "item", "rev": 1, "status": "open"}, WORKER)
        blocked = {**body, "rev": item["rev"], "status": "blocked", "holder": WORKER}
        transition = self.queues.append("work", {**blocked, "kind": "transition"}, WORKER, refs=[seed["id"]])
        event = self.queues.append("work", {**blocked, "kind": "wait", "body": canonical(wait).decode()},
                                   WORKER, refs=[transition["id"]])
        thread = self.thread(item["id"])
        self.assertEqual(thread["item"]["status"], item["status"])
        self.assertEqual(thread["events"][-1][0]["id"], event["id"])
        return thread

    def round_trip(self, item, thread, observations, shared):
        def assert_waiting():
            self.assertEqual(self.store.get(item["id"]), item)
            self.assertEqual(self.thread(item["id"]), thread)

        def wait_event_lookup(identifier):
            replay = self.thread(item["id"])
            if replay["item"]["holder"] == WORKER:
                return next((event for event, _ in replay["events"] if event["id"] == identifier), None)

        def replay():
            return read_current_results(self.query, lambda mid: self.ctx.dispatch("message_read", {"id": mid}),
                                        event, holder=WORKER)

        def append_result(observation):
            return append_current_observation(
                self.query, self.schema, self.queues, observation, holder=WORKER,
                receipt_lookup=partial(Publication.read_receipt, self.project.root),
                source_record_lookup=lambda rid: shared.get(rid, expected_digest=observation["record_digest"])[0],
                clock=lambda: "2026-01-01T00:00:00+00:00",
            )

        assert_waiting()  # polling and immutable delivery did not resolve either work representation
        event, _ = thread["events"][-1]
        wake = self.queues.root / "wake" / "worker"
        sources = {}
        ack_history = self.queues.read(ACK_QUEUE, "host", cursor=0)["messages"]
        delivered_before = self.ctx.message_acks.delivered.copy()
        for observation in observations:
            wake.unlink(missing_ok=True)  # discard wake from the wait, poll or preceding result
            row = append_result(observation)
            self.assertTrue(wake.is_file())
            assert_waiting()
            self.assertEqual((row["author"], row["refs"]), ("host", [event["id"]]))
            self.assertFalse(self.queues.delivered(QUEUE, row["seq"], WORKER))
            binding = Source(QUEUE, row["id"], digest(canonical(row["body"])),
                             digest(canonical(row["refs"])), ACK_QUEUE)
            self.assertEqual(self.ctx.message_acks.selected({"ack_events": [binding.token("worker")]}), [])
            sources[row["id"]] = (row, observation, binding)
        self.assertEqual(self.ctx.message_acks.delivered, delivered_before)
        results = replay()
        self.assertEqual(self.queues.read(ACK_QUEUE, "host", cursor=0)["messages"], ack_history)
        self.assertCountEqual([message["id"] for message, _ in results], sources.keys())
        self.assertEqual(self.ctx.message_acks.delivered - delivered_before,
                         {message["ack_token"] for message, _ in results})
        assert_waiting()

        wake.unlink()
        for message, detail in results:
            row, observation, binding = sources[message["id"]]
            token = binding.token("worker")
            self.assertEqual(message, {**row, "ack_token": token})
            self.assertEqual(detail, observation)
            self.assertTrue(self.queues.delivered(QUEUE, row["seq"], WORKER))
            # Only the exact queue handoff is ackable here, not its legacy record token.
            selected = self.ctx.message_acks.selected({"ack_events": [observation["ack_token"], token]})
            self.assertEqual(selected, [asdict(binding)])
            self.assertTrue(Source(**selected[0]).append(self.queues, "worker", token))
            ack = self.queues.message(token[:32], "host")
            self.assertEqual((ack["queue"], ack["author"], ack["refs"]), (ACK_QUEUE, "host", [row["id"]]))
            self.assertEqual(ack["body"], {
                "source_queue": QUEUE, "source_id": row["id"], "source_digest": binding.body_digest,
                "source_refs_digest": binding.refs_digest, "ack_token": token, "principal": WORKER,
            })
            self.assertEqual(process_ack(self.queues, ack["id"], wait_event_lookup=wait_event_lookup), "removed")
            for identifier in (row["id"], ack["id"]):
                self.assertEqual(self.queues.message(identifier, "host")["removed"]["by"], "host")
            self.assertFalse(wake.exists())
            assert_waiting()
            # A repeated legacy delivery after acknowledgement must not recreate
            # the retired declared result or wake the holder again.
            self.assertIsNone(append_result(observation))
            self.assertFalse(wake.exists())
        self.assertEqual(replay(), [])

    def test_receipt_pinned_ci_and_publication_notice_and_result(self):
        pinned = self.block("pinned")
        pinned_thread = self.declare_wait(pinned)
        snapshot = self.project.snapshots.get()
        publication = self.block("publication", wait={"kind": "publication_ci", "snapshot_id": snapshot["id"],
                                                     "checks": self.wait["checks"]})
        publication_thread = self.declare_wait(publication)
        # Seed a local receipt for a fictional external publication; no VCS write.
        receipt = Publication.record_external(
            self.project.root, branch="published", published_sha=SHA, approval="test",
            code_digest=snapshot["code_digest"], snapshot_id=snapshot["id"], snapshots=self.project.snapshots,
            projection=public_source_identity(snapshot["files"]),
        )
        polled, reader = self.poll(self.rows("failure"))
        self.assertTrue(polled["ok"], polled)
        reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        observations, _ = ci_waits.delivery(self.store, "worker")
        shared = ci_waits.shared_store(self.store)
        self.assertCountEqual([(event["work_item"], event["kind"], event["publication_id"])
                               for event in observations],
                              [(pinned["id"], "ci", self.receipt["publication_id"]),
                               (publication["id"], "ci", receipt["publication_id"]),
                               (publication["id"], "publication_recorded", receipt["publication_id"])])
        for item, thread in ((pinned, pinned_thread), (publication, publication_thread)):
            with self.subTest(wait=item["wait"]["kind"]):
                self.round_trip(item, thread, [event for event in observations if event["work_item"] == item["id"]],
                                shared)
        self.assertEqual(ci_waits.delivery(self.store, "worker")[0], observations)

    def test_stale_ci_observation_is_not_appended_after_declared_wait_advance(self):
        item = self.block("stale-declared-wait")
        first_thread = self.declare_wait(item)
        self.poll()  # capture a receipt-bound source observation at the old revision
        observations, _ = ci_waits.delivery(self.store, "worker")
        observation, = observations
        old_wait_event = first_thread["events"][-1][0]

        transition = self.queues.append(
            "work", {"kind": "transition", "item": item["id"], "rev": item["rev"] + 1,
                    "title": item["title"], "status": "doing", "holder": WORKER},
            WORKER, refs=[old_wait_event["id"]])
        self.queues.append(
            "work", {"kind": "wait", "item": item["id"], "rev": item["rev"] + 1,
                    "title": item["title"], "status": "doing", "holder": WORKER,
                    "body": canonical(item["wait"]).decode()},
            WORKER, refs=[transition["id"]])
        current_thread = self.thread(item["id"])
        self.assertEqual(current_thread["item"]["rev"], item["rev"] + 1)
        self.assertEqual(self.store.get(item["id"]), item)  # dedicated authority is untouched

        wake = self.queues.root / "wake" / "worker"
        wake.unlink(missing_ok=True)
        shared = ci_waits.shared_store(self.store)
        self.assertIsNone(append_current_observation(
            self.query, self.schema, self.queues, observation, holder=WORKER,
            receipt_lookup=partial(Publication.read_receipt, self.project.root),
            source_record_lookup=lambda rid: shared.get(rid, expected_digest=observation["record_digest"])[0],
            clock=lambda: "2026-01-01T00:00:00+00:00",
        ))
        self.assertFalse(wake.exists())
        self.assertEqual(read_current_results(
            self.query, lambda mid: self.ctx.dispatch("message_read", {"id": mid}),
            old_wait_event, holder=WORKER), [])

    def test_same_revision_wait_mismatch_is_not_forwarded(self):
        item = self.block("mismatched-declared-wait")
        declared_wait = {**item["wait"], "checks": ["unit"]}
        thread = self.declare_wait(item, wait=declared_wait)
        self.poll()  # the legacy source still describes the dedicated store's exact wait
        observations, _ = ci_waits.delivery(self.store, "worker")
        observation, = observations
        wait_event = thread["events"][-1][0]
        self.assertEqual(observation["rev"], thread["item"]["rev"])
        self.assertNotEqual(observation["wait_digest"], digest(canonical(declared_wait)))

        wake = self.queues.root / "wake" / "worker"
        wake.unlink(missing_ok=True)
        shared = ci_waits.shared_store(self.store)
        self.assertIsNone(append_current_observation(
            self.query, self.schema, self.queues, observation, holder=WORKER,
            receipt_lookup=partial(Publication.read_receipt, self.project.root),
            source_record_lookup=lambda rid: shared.get(rid, expected_digest=observation["record_digest"])[0],
            clock=lambda: "2026-01-01T00:00:00+00:00",
        ))
        self.assertFalse(wake.exists())
        self.assertEqual(read_current_results(
            self.query, lambda mid: self.ctx.dispatch("message_read", {"id": mid}),
            wait_event, holder=WORKER), [])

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
        thread = self.declare_wait(item)
        poll(1030)
        observations, _ = proposal_waits.delivery(self.store, "worker")
        observation, = observations
        self.assertEqual((observation["kind"], observation["state"]), ("proposal_merged", "merged"))
        self.round_trip(item, thread, observations, proposal_waits.shared_store(self.store))
        self.assertEqual(proposal_waits.delivery(self.store, "worker")[0], observations)
