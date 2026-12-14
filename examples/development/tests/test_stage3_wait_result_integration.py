"""Replay real wait observations through the declared Stage-3 result and ack queues."""
from dataclasses import asdict, replace
from functools import partial
from pathlib import Path
import sys
import tomllib
from unittest.mock import Mock, PropertyMock, patch

ROOT = Path(__file__).resolve().parents[3]
with patch.object(sys, "path", [str(ROOT / "tests"), str(ROOT),
                                str(Path(__file__).resolve().parents[1]), *sys.path]):
    from examples.development.tests.work_resolution_fixtures import archive_rows
    from support import Fixture
    from test_ci_waits import CiWaitFixture, SHA
    from examples.development.work_catalog import (
        QUEUE as CATALOG_QUEUE, catalog_id, existing_candidate_write,
    )
    from examples.development.work_view import (
        ConversionError, WAIT_RESOLUTION_REASON, project as replay_rows, project_thread,
    )
    from examples.development.work_wait_results import (
        ACK_QUEUE, QUEUE, admit_receipt_wait, append_current_observation, build_result,
        mirror_current_observation, process_ack, read_current_results, schedule_receipt_waits, validate_result,
    )

from mizu import ci_waits, proposal_waits
from mizu.shared_records import ack_handle
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.kernel import parse_queues
from mizu.message_acks import Source
from mizu.project import Project
from mizu.publication import Publication
from mizu.shared_records import KindPolicy, SharedRecords
from mizu.vcs_proposal_poll import poll_proposals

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

    def append_resolution(self, item, wait, message, detail):
        proof = canonical({"wait_rev": item["rev"], "wait_digest": digest(canonical(item["wait"])),
                           "evidence": self.result_evidence(message, detail)})
        return self.queues.append(
            "work", {"kind": "transition", "item": item["id"], "title": item["title"],
                     "status": "open", "rev": item["rev"] + 1, "holder": WORKER,
                     "reason": WAIT_RESOLUTION_REASON, "proof": digest(proof), "proof_bundle": proof.decode()},
            WORKER, refs=[wait["id"], message["id"]])

    @staticmethod
    def result_evidence(message, detail):
        return {"result_id": message["id"], "observed_at": message["body"]["observed_at"], "detail": detail}

class Stage3WaitResultIntegrationTests(DeclaredWorkQueues, CiWaitFixture):
    def declared_vcs_overrides(self):
        # Legacy poller coverage stays scoped away from queue-only fixtures.
        return {"ci_branch": "published", "poll_proposals_enabled": True,
                "observation_queue": "proposals"}

    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def mirror(self, observation, shared, manifest):
        return mirror_current_observation(
            self.query, self.schema, self.queues, observation, holder=WORKER,
            source_store=shared, manifest=manifest,
            receipt_lookup=partial(Publication.read_receipt, self.project.root), clock=lambda: STAMP,
        )

    def test_mirror_drains_one_source_at_a_time_without_acking_the_declared_result(self):
        items = [self.block(key) for key in ("first", "second")]
        threads = {item["id"]: self.declare_wait(item) for item in items}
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
        self.assertCountEqual([first["work_item"], second["work_item"]], threads)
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
            self.assertEqual(self.thread(item["id"]), threads[item["id"]])

    def test_mirror_retries_source_ack_from_live_result_or_tombstone(self):
        threads = {item["id"]: self.declare_wait(item)
                   for item in (self.block("live-retry"), self.block("removed-retry"))}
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
                event = threads[observation["work_item"]]["events"][-1][0]
                identifier = build_result("ci", event, holder=WORKER, detail=observation,
                                          observed_at=observation["observed_at"])["id"]
                with patch.object(shared, "acknowledge", side_effect=OSError("source receipt unavailable")) as ack:
                    with self.assertRaisesRegex(OSError, "source receipt unavailable"):
                        self.mirror(observation, shared, manifest)
                ack.assert_called_once_with("worker", [asdict(manifest[0])], manifest=manifest)
                self.assertEqual(self.queues.message(identifier, "host")["body"]["detail"],
                                 canonical(observation).decode())
                if removed:
                    self.queues.remove(identifier, "host")
                expected = self.queues.message(identifier, "host")
                self.assertEqual("removed" in expected, removed)
                self.assertEqual(page(), (observations, manifest))

                wake.unlink(missing_ok=True)
                self.assertEqual(self.mirror(observation, shared, manifest), expected)
                self.assertEqual(self.mirror(observation, shared, manifest), expected)  # already acked
                self.assertTrue(shared.received("worker", observation["record_id"], observation["record_digest"]))
                self.assertFalse(wake.exists())
        self.assertEqual(page(), ([], ()))

    def test_mirror_drains_superseded_head_without_a_declared_result(self):
        items = {item["id"]: item for item in (self.block("stale-head"), self.block("later-source"))}
        threads = {item_id: self.declare_wait(item) for item_id, item in items.items()}
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        shared = ci_waits.shared_store(self.store)
        page = partial(ci_waits.delivery, self.store, "worker", limit=1)
        observations, manifest = page()
        stale, = observations
        entry, = manifest
        item_id = stale["work_item"]
        previous = threads[item_id]["events"][-1][0]
        self.queues.append("work", {"kind": "transition", "item": item_id, "rev": stale["rev"] + 1,
                                   "title": items[item_id]["title"], "status": "doing", "holder": WORKER},
                           WORKER, refs=[previous["id"]])
        threads[item_id] = self.thread(item_id)
        self.assertEqual(threads[item_id]["item"]["rev"], stale["rev"] + 1)
        self.assertEqual(page(), (observations, manifest))

        wake = self.queues.root / "wake" / "worker"
        wake.unlink(missing_ok=True)
        delivered_before = self.ctx.message_acks.delivered.copy()
        with patch.object(shared, "acknowledge", wraps=shared.acknowledge) as ack:
            with self.assertRaisesRegex(ValueError, "immutable source record"):
                self.mirror({**stale, "conclusion": "failure"}, shared, manifest)
            with patch.object(Publication, "read_receipt", return_value=None):
                with self.assertRaisesRegex(ValueError, "exact publication receipt"):
                    self.mirror(stale, shared, manifest)
            ack.assert_not_called()
            self.assertIsNone(self.mirror(stale, shared, manifest))
            ack.assert_called_once_with("worker", [asdict(entry)], manifest=manifest)
        self.assertTrue(shared.received("worker", stale["record_id"], stale["record_digest"]))
        later, = page()[0]
        self.assertEqual({item_id, later["work_item"]}, set(items))
        self.assertFalse(shared.received("worker", later["record_id"], later["record_digest"]))
        self.assertFalse(wake.exists())
        self.assertEqual(self.ctx.message_acks.delivered, delivered_before)
        for queue in (QUEUE, ACK_QUEUE):
            self.assertEqual(self.queues.read(queue, "host", cursor=0)["messages"], [])
        for item_id, item in items.items():
            self.assertEqual(self.store.get(item_id), item)
            self.assertEqual(self.thread(item_id), threads[item_id])

    def test_work_advancing_during_source_lookup_cannot_publish_a_stale_result(self):
        items = {mode: self.block(mode) for mode in ("prepare", "mirror", "incomplete")}
        threads = {mode: self.declare_wait(item) for mode, item in items.items()}
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        shared = ci_waits.shared_store(self.store)
        observations, manifest = ci_waits.delivery(self.store, "worker")
        by_item = {obs["work_item"]: obs for obs in observations}
        wake = self.queues.root / "wake" / "worker"
        delivered_before = self.ctx.message_acks.delivered.copy()
        get, query = shared.get, self.query

        for mode, item in items.items():
            with self.subTest(mode=mode):
                observation = by_item[item["id"]]
                event = threads[mode]["events"][-1][0]
                advanced = None

                def source_record_lookup(record_id, *, expected_digest):
                    nonlocal advanced
                    if advanced is not None:  # receipt writing may read the same source again
                        return get(record_id, expected_digest=expected_digest)
                    self.queues.append(
                        "work", {"kind": "transition", "item": item["id"], "rev": item["rev"] + 1,
                                 "title": item["title"], "status": "doing", "holder": WORKER},
                        WORKER, refs=[event["id"]])
                    advanced = self.thread(item["id"])
                    wake.unlink(missing_ok=True)  # isolate the copy's wake from polling and work writes
                    return get(record_id, expected_digest=expected_digest)

                def query_during_copy(args):
                    page = query(args)
                    return {**page, "pending": True} if mode == "incomplete" and advanced else page

                with (patch.object(shared, "get", side_effect=source_record_lookup),
                      patch.object(self, "query", side_effect=query_during_copy)):
                    if mode == "prepare":
                        self.assertIsNone(append_current_observation(
                            self.query, self.schema, self.queues, observation, holder=WORKER,
                            receipt_lookup=partial(Publication.read_receipt, self.project.root),
                            source_record_lookup=lambda rid: shared.get(
                                rid, expected_digest=observation["record_digest"])[0], clock=lambda: STAMP,
                        ))
                    elif mode == "mirror":
                        self.assertIsNone(self.mirror(observation, shared, manifest))
                    else:
                        with self.assertRaisesRegex(ConversionError, "not exhausted"):
                            self.mirror(observation, shared, manifest)
                self.assertIsNotNone(advanced)
                self.assertEqual(advanced["item"]["rev"], item["rev"] + 1)
                self.assertEqual(self.thread(item["id"]), advanced)
                self.assertEqual(self.store.get(item["id"]), item)
                self.assertFalse(wake.exists())

        mirrored = by_item[items["mirror"]["id"]]["record_id"]
        self.assertEqual([entry.record_id for entry in manifest
                          if shared.received("worker", entry.record_id, entry.record_digest)], [mirrored])
        self.assertEqual(self.ctx.message_acks.delivered, delivered_before)
        for queue in (QUEUE, ACK_QUEUE):
            self.assertEqual(self.queues.read(queue, "host", cursor=0)["head"], 0)

    def test_mirror_requires_complete_replay_and_exact_source_evidence(self):
        thread = self.declare_wait(self.block("invalid-mirror"))
        polled, _ = self.poll()
        self.assertTrue(polled["ok"], polled)
        shared = ci_waits.shared_store(self.store)
        observations, manifest = ci_waits.delivery(self.store, "worker")
        observation, = observations
        wake = self.queues.root / "wake" / "worker"
        wake.unlink(missing_ok=True)
        query = self.query
        with patch.object(self, "query", side_effect=lambda args: {**query(args), "pending": True}):
            with self.assertRaisesRegex(ConversionError, "not exhausted"):
                self.mirror(observation, shared, manifest)
        with self.assertRaisesRegex(ValueError, "not in the frozen"):
            self.mirror(observation, shared, ())
        with self.assertRaisesRegex(ValueError, "immutable source record"):
            self.mirror({**observation, "conclusion": "failure"}, shared, manifest)
        with patch.object(Publication, "read_receipt", return_value=None):
            with self.assertRaisesRegex(ValueError, "exact publication receipt"):
                self.mirror(observation, shared, manifest)
        self.assertEqual(ci_waits.delivery(self.store, "worker"), (observations, manifest))
        self.assertFalse(wake.exists())
        self.assertEqual(read_current_results(self.query, lambda mid: self.ctx.dispatch("message_read", {"id": mid}),
                                              thread["events"][-1][0], holder=WORKER), [])

    def round_trip(self, item, thread, observations, shared, *, manifest=None, resolution_detail=None):
        message_lookup = partial(self.queues.message, actor="host")
        replay_work = partial(self.thread, item["id"], message_lookup=message_lookup)

        def assert_waiting():
            self.assertEqual(self.store.get(item["id"]), item)
            self.assertEqual(replay_work(), thread)

        def wait_event_lookup(identifier):
            replay = replay_work()
            if replay["item"]["holder"] == WORKER:
                return next((event for event, _ in replay["events"] if event["id"] == identifier), None)

        def replay():
            return read_current_results(self.query, lambda mid: self.ctx.dispatch("message_read", {"id": mid}),
                                        event, holder=WORKER)

        def append_result(observation):
            if manifest is not None:
                source = ("worker", observation["record_id"], observation["record_digest"])
                self.assertFalse(shared.received(*source))
                row = self.mirror(observation, shared, manifest)
                self.assertTrue(shared.received(*source))
                return row
            return append_current_observation(
                self.query, self.schema, self.queues, observation, holder=WORKER,
                receipt_lookup=partial(Publication.read_receipt, self.project.root),
                source_record_lookup=lambda rid: shared.get(rid, expected_digest=observation["record_digest"])[0],
                clock=lambda: STAMP,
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

        expected_work = thread
        if resolution_detail is not None:
            (message, detail), = ((msg, decoded) for msg, decoded in results
                                  if decoded["kind"] == resolution_detail["kind"])
            self.assertEqual({key: detail[key] for key in resolution_detail}, resolution_detail)
            resolved_id = message["id"]
            resolution = self.append_resolution(item, event, message, detail)
            self.assertEqual(resolution["refs"], [event["id"], resolved_id])
            expected_work = replay_work()
            view = expected_work["item"]
            self.assertEqual((view["status"], view["rev"], view["holder"]), ("open", item["rev"] + 1, WORKER))
            self.assertNotIn("wait", view)
            self.assertEqual(view["wait_resolution"], {
                "wait_rev": item["rev"], "wait_digest": digest(canonical(item["wait"])),
                "evidence": self.result_evidence(message, detail),
            })
            for notice, detail in results:
                if detail["kind"] != "publication_recorded":
                    continue
                # Replay the same transition with only its evidence changed to the live notice.
                proof = canonical({**view["wait_resolution"], "evidence": self.result_evidence(notice, detail)})
                attempt = {**resolution, "refs": [event["id"], notice["id"]],
                           "body": {**resolution["body"], "proof": digest(proof), "proof_bundle": proof.decode()}}
                with self.assertRaisesRegex(ConversionError, "does not match the terminal wait result"):
                    replay_rows([*(row for row, _ in thread["events"]), attempt], self.schema,
                                message_lookup=message_lookup)

        wake.unlink()
        for message, detail in results:
            row, observation, binding = sources[message["id"]]
            token = binding.token("worker")
            self.assertEqual(message, {**row, "ack_token": token, "ack_handle": ack_handle(self.ctx, token)})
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
            self.assertEqual(self.queues.message(ack["id"], "host")["removed"]["by"], "host")
            tombstone = self.queues.message(row["id"], "host")
            self.assertNotIn("body", tombstone)
            self.assertEqual(tombstone["removed"]["binding"], {
                "author": "host", "body_digest": binding.body_digest, "refs_digest": binding.refs_digest,
                "deliver_at": None,
            })
            self.assertEqual(replay_work(), expected_work)
            self.assertEqual(self.store.get(item["id"]), item)
            self.assertFalse(wake.exists())
            if manifest is None:
                # A repeated legacy delivery must not resurrect a retired result.
                self.assertIsNone(append_result(observation))
                self.assertFalse(wake.exists())
        self.assertEqual(replay(), [])

    def test_resolution_and_result_ack_obey_queue_commit_order(self):
        for resolve_first in (True, False):
            with self.subTest(resolve_first=resolve_first):
                item = self.block(f"resolve-first-{resolve_first}")
                thread = self.declare_wait(item)
                wait, _ = thread["events"][-1]
                polled, _ = self.poll()
                self.assertTrue(polled["ok"], polled)
                shared = ci_waits.shared_store(self.store)
                observations, manifest = ci_waits.delivery(self.store, "worker")
                observation = next(o for o in observations if o["work_item"] == item["id"])
                result = self.mirror(observation, shared, manifest)
                result_id = result["id"]
                read = lambda mid: self.ctx.dispatch("message_read", {"id": mid})
                (message, detail), = read_current_results(self.query, read, wait, holder=WORKER)
                self.assertEqual(detail, observation)
                state = {"kind": "transition", "item": item["id"], "title": item["title"],
                         "status": "open", "rev": item["rev"] + 1, "holder": WORKER}
                append_resolution = partial(self.append_resolution, item, wait, message, detail)
                replay = partial(self.thread, item["id"], message_lookup=partial(self.queues.message, actor="host"))
                token = message["ack_token"]
                selected, = self.ctx.message_acks.selected({"ack_events": [token]})
                self.assertTrue(Source(**selected).append(self.queues, "worker", token))
                ack_id = token[:32]
                self.assertEqual(replay(), thread)  # the ack alone does not resolve the wait
                if resolve_first:
                    resolution = append_resolution()
                    self.assertEqual(replay()["item"]["status"], "open")
                remove = self.queues.remove

                def interleave(identifier, actor, **guard):
                    if not resolve_first and identifier == ack_id:
                        # The removal won, but the exact ack still awaits removal.
                        with self.assertRaisesRegex(Denied, f"Reference {result_id} is not a message"):
                            append_resolution()
                    return remove(identifier, actor, **guard)

                def wait_lookup(identifier):
                    current = replay()
                    self.assertEqual(current["item"]["holder"], WORKER)
                    return next(event for event, _ in current["events"] if event["id"] == identifier)

                with patch.object(self.queues, "remove", side_effect=interleave):
                    self.assertEqual(process_ack(self.queues, ack_id, wait_event_lookup=wait_lookup), "removed")
                self.assertEqual(self.queues.message(ack_id, "host")["removed"]["by"], "host")
                self.assertIn("removed", self.queues.message(result_id, "host"))
                if resolve_first:
                    view = replay()["item"]
                    self.assertEqual((view["status"], view["holder"]), ("open", WORKER))
                    self.assertEqual(view["wait_resolution"]["evidence"], self.result_evidence(message, detail))
                    # Even identical wait criteria at a later event cannot see the old result.
                    blocked = {**state, "rev": state["rev"] + 1, "status": "blocked"}
                    tail = self.queues.append("work", blocked, WORKER, refs=[resolution["id"]])
                    newer_wait = self.queues.append("work", {**blocked, "kind": "wait", "body": wait["body"]["body"]},
                                                    WORKER, refs=[tail["id"]])
                    self.assertEqual(replay()["events"][-1][0]["id"], newer_wait["id"])
                    self.assertEqual(read_current_results(self.query, read, newer_wait, holder=WORKER), [])
                else:
                    self.assertEqual(replay(), thread)
                self.assertEqual(self.store.get(item["id"]), item)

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
        checks = self.rows("failure")
        extra = {"check": "other", "sha": SHA, "state": "success", "run": "run-other"}
        polled, reader = self.poll([extra, *checks])
        self.assertTrue(polled["ok"], polled)
        reader.assert_called_once_with(self.config.vcs, "status", {"branch": "published", "sha": SHA})
        observations, manifest = ci_waits.delivery(self.store, "worker")
        shared = ci_waits.shared_store(self.store)
        self.assertCountEqual([(event["work_item"], event["kind"], event["publication_id"])
                               for event in observations],
                              [(pinned["id"], "ci", self.receipt["publication_id"]),
                               (publication["id"], "ci", receipt["publication_id"]),
                               (publication["id"], "publication_recorded", receipt["publication_id"])])
        pinned_events = [event for event in observations if event["work_item"] == pinned["id"]]
        self.round_trip(pinned, pinned_thread, pinned_events, shared)
        self.assertEqual(ci_waits.delivery(self.store, "worker"), (observations, manifest))
        publication_events = [event for event in observations if event["work_item"] == publication["id"]]
        self.round_trip(publication, publication_thread, publication_events, shared, manifest=manifest,
                        resolution_detail={"kind": "ci", "publication_id": receipt["publication_id"],
                                           "branch": "published", "sha": SHA, "snapshot_id": snapshot["id"],
                                           "code_digest": snapshot["code_digest"], "snapshot_relation": "exact",
                                           "checks": checks, "conclusion": "failure"})
        self.assertEqual(ci_waits.delivery(self.store, "worker")[0], pinned_events)


    def test_stale_ci_observation_is_not_appended_after_declared_wait_advance(self):
        item = self.block("stale-declared-wait")
        first_thread = self.declare_wait(item)
        self.poll()  # capture a receipt-bound source observation at the old revision
        observations, manifest = ci_waits.delivery(self.store, "worker")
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
            clock=lambda: STAMP,
        ))
        self.assertEqual(ci_waits.delivery(self.store, "worker"), (observations, manifest))
        self.assertFalse(wake.exists())
        self.assertEqual(read_current_results(
            self.query, lambda mid: self.ctx.dispatch("message_read", {"id": mid}),
            old_wait_event, holder=WORKER), [])

    def test_same_revision_wait_mismatch_is_not_forwarded(self):
        item = self.block("mismatched-declared-wait")
        declared_wait = {**item["wait"], "checks": ["unit"]}
        thread = self.declare_wait(item, wait=declared_wait)
        self.poll()  # the legacy source still describes the dedicated store's exact wait
        observations, manifest = ci_waits.delivery(self.store, "worker")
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
            clock=lambda: STAMP,
        ))
        self.assertIsNone(self.mirror(observation, shared, manifest))
        self.assertEqual(ci_waits.delivery(self.store, "worker"), (observations, manifest))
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
        observations, manifest = proposal_waits.delivery(self.store, "worker")
        shared = proposal_waits.shared_store(self.store)
        self.assertEqual(len(observations), 1)
        expected_wait = {"kind": "proposal_merged", "publication_id": self.receipt["publication_id"],
                         "proposal_id": row["id"], "head": row["head"], "base": row["base"]}
        self.assertEqual(item["wait"], expected_wait)
        self.round_trip(item, thread, observations, shared, manifest=manifest,
                        resolution_detail={"kind": "proposal_merged", "state": "merged", "wait": expected_wait})
        self.assertEqual(proposal_waits.delivery(self.store, "worker"), ([], ()))


class QueueOnlyReceiptWaitTests(DeclaredWorkQueues, Fixture):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(Project, "work_items", create=True, new_callable=PropertyMock,
                                       side_effect=AssertionError("protected work store read")))
        snapshot = self.project.snapshots.get()
        publication = Publication(
            self.project.root, "a" * 40, snapshot["code_digest"], "published", "push",
            projection=public_source_identity(snapshot["files"]))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        self.receipt = publication.complete(
            intent, SHA, snapshot_id=snapshot["id"], snapshots=self.project.snapshots)
        self.shared = SharedRecords(self.root / "source-fixtures", {
            "ci.wait": KindPolicy(frozenset({"host.ci"}), ci_waits._validate_record),
            "proposal.wait": KindPolicy(frozenset({"host.vcs"}), proposal_waits._validate, maximum=8192),
        })
        self.wake = self.queues.root / "wake" / "worker"
        self.message_lookup = partial(self.queues.message, actor="host")
        self.read = lambda mid: self.ctx.dispatch("message_read", {"id": mid})

    def fixture_wait(self, kind):
        receipt_id = self.receipt["publication_id"]
        pins = {"publication_id": receipt_id, "branch": "published", "sha": SHA}
        if kind == "proposal_merged":
            row = {"id": "forge:owner/repo#1", "state": "merged", "draft": False,
                   "head": {"repo": "owner/repo", "ref": "refs/heads/published", "sha": SHA},
                   "base": {"repo": "owner/repo", "ref": "refs/heads/main", "sha": "d" * 40}}
            wait = {"kind": kind, "publication_id": receipt_id, "proposal_id": row["id"],
                    "head": row["head"], "base": row["base"]}
            return wait, {"complete": True, "proposals": [row]}, {"kind": kind, "state": "merged", "wait": wait}
        names = ["lint", "unit"]
        checks = [{"check": name, "sha": SHA, "state": "failure", "run": f"run-{name}"} for name in names]
        extra = {"check": "other", "sha": SHA, "state": "success"}
        facts = {"complete": True, "branch": "published", "sha": SHA, "checks": [extra, *reversed(checks)]}
        wait = {"kind": kind, "checks": names, "branch": "published"}
        if kind == "publication_ci":
            snapshot = {key: self.receipt[key] for key in ("snapshot_id", "code_digest")}
            wait.update(snapshot)
            pins.update(snapshot_relation="exact", **snapshot)
        else:
            wait.update(publication_id=receipt_id, sha=SHA)
        return wait, facts, {**pins, "kind": "ci", "checks": checks, "conclusion": "failure", "observed_at": STAMP}

    def declare(self, wait, *, catalog=False, key=None):
        item = {"id": f"wi_{digest(canonical([wait, key]))[:32]}", "title": "Observe result",
                "rev": 2, "status": "blocked", "wait": wait}
        thread = self.declare_wait(item)
        if catalog:
            self.candidate(item["id"], thread["events"][0][0]["id"])
        self.wake.unlink(missing_ok=True)
        return item, thread

    def candidate(self, item_id, seed):
        self.queues.append(CATALOG_QUEUE, {"kind": "active", "item": item_id, "seed_event": seed}, WORKER,
                           id=catalog_id(item_id, seed))

    def schedule(self, reader, *, observed_at=STAMP, **bounds):
        return schedule_receipt_waits(
            self.query, self.schema, self.queues, read_observation=reader,
            receipt_lookup=partial(Publication.read_receipt, self.project.root),
            source_store=self.shared, observed_at=observed_at, **bounds,
        )

    def admit(self, item, facts, receipt=None):
        if receipt is None:
            receipt_lookup = partial(Publication.read_receipt, self.project.root)
            publication_id = self.receipt["publication_id"]
        else:
            publication_id = receipt["publication_id"]
            receipt_lookup = {publication_id: receipt}.get
        return admit_receipt_wait(self.query, self.schema, self.queues, item["id"], facts,
                                  publication_id=publication_id, receipt_lookup=receipt_lookup,
                                  source_store=self.shared, observed_at=STAMP)

    def test_scheduled_waits_wake_worker_and_require_exact_resolution(self):
        for kind in ("ci", "publication_ci", "proposal_merged"):
            with self.subTest(kind=kind):
                wait, facts, expected = self.fixture_wait(kind)
                item, thread = self.declare(wait, catalog=True)

                def schedule(facts, *, observed_at=STAMP):
                    def observe(item_id, current_wait):
                        self.assertEqual((item_id, current_wait), (item["id"], wait))
                        return self.receipt["publication_id"], facts

                    return self.schedule(observe, observed_at=observed_at)

                event, _ = thread["events"][-1]
                replay = partial(self.thread, item["id"], message_lookup=self.message_lookup)
                results = [(facts, expected)]
                if kind == "publication_ci":
                    notice = {k: expected[k] for k in ("publication_id", "branch", "sha", "snapshot_id",
                                                       "code_digest")}
                    results.insert(0, (None, {**notice, "kind": "publication_recorded",
                                               "observed_at": self.receipt.get("recorded_at", STAMP)}))
                for source_facts, payload in results:
                    before = self.ctx.message_acks.delivered.copy()
                    ack_head = self.queues.read(ACK_QUEUE, "host", cursor=0)["head"]
                    row, = schedule(source_facts)
                    self.assertTrue(self.wake.is_file())
                    self.assertEqual(replay(), thread)
                    self.assertEqual(self.ctx.message_acks.delivered, before)
                    self.assertFalse(self.queues.delivered(QUEUE, row["seq"], WORKER))
                    self.wake.unlink()
                    self.assertEqual(schedule(source_facts), [row])
                    self.assertFalse(self.wake.exists())

                    delivered = read_current_results(self.query, self.read, event, holder=WORKER)
                    (message, detail), = [(msg, details) for msg, details in delivered if msg["id"] == row["id"]]
                    self.assertEqual(self.ctx.message_acks.delivered - before, {message["ack_token"]})
                    subject = {"work_item": item["id"], "holder": "worker", "rev": item["rev"]}
                    trust = "publication-record" if source_facts is None else "external-untrusted"
                    expected_payload = {**payload, **subject, "trust": trust}
                    if kind != "proposal_merged":
                        expected_payload["wait_digest"] = digest(canonical(wait))
                    envelope, computed = self.shared.get(detail["record_id"], expected_digest=detail["record_digest"])
                    self.assertEqual(envelope["subject"], subject)
                    self.assertEqual(envelope["payload"], expected_payload)
                    self.assertEqual(detail, {**expected_payload, "record_id": envelope["id"],
                                              "record_digest": computed, "ack_token": detail["ack_token"]})
                    self.assertTrue(self.shared.received("worker", envelope["id"], computed))

                    result = build_result(payload["kind"], event, holder=WORKER,
                                          observed_at=payload.get("observed_at", STAMP), detail=detail)
                    self.assertEqual({key: row[key] for key in result}, result)
                    self.assertEqual((row["queue"], row["author"], row["deliver_at"]), (QUEUE, "host", None))
                    self.assertEqual(row["body"]["wait_digest"], digest(canonical(wait)))
                    self.assertEqual((row["body"]["wait_rev"], row["refs"]), (2, [event["id"]]))
                    self.assertEqual(replay(), thread)
                    self.assertEqual(self.queues.read(ACK_QUEUE, "host", cursor=ack_head)["messages"], [])
                    binding = Source(QUEUE, row["id"], digest(canonical(row["body"])),
                                     digest(canonical(row["refs"])), ACK_QUEUE)
                    token = binding.token("worker")
                    self.assertEqual(message, {**row, "ack_token": token, "ack_handle": ack_handle(self.ctx, token)})
                    selected = self.ctx.message_acks.selected({"ack_events": [detail["ack_token"], token]})
                    self.assertEqual(selected, [asdict(binding)])
                    self.assertTrue(Source(**selected[0]).append(self.queues, "worker", token))
                    ack_id = token[:32]
                    self.assertEqual(self.message_lookup(ack_id)["refs"], [row["id"]])
                    self.assertEqual(replay(), thread)  # result delivery and explicit ack do not resolve
                    self.assertFalse(self.wake.exists())
                    if source_facts is None:  # even processing the notice's ack leaves work waiting
                        self.assertEqual(process_ack(self.queues, ack_id, wait_event_lookup={event["id"]: event}.get),
                                         "removed")
                        self.assertEqual(replay(), thread)
                        tombstone = self.message_lookup(row["id"])
                        self.assertEqual(schedule(None, observed_at=LATER), [tombstone])
                        self.assertFalse(self.wake.exists())
                        notice_id, notice_detail, notice_message = row["id"], detail, message

                proof = {"wait_rev": 2, "wait_digest": digest(canonical(wait)),
                         "evidence": self.result_evidence(message, detail)}
                resolution = self.append_resolution(item, event, message, detail)
                self.assertEqual(resolution["refs"], [event["id"], row["id"]])
                invalid = [([event["id"]], proof, "matching result reference")]
                altered = {**proof["evidence"], "detail": {**detail, "trust": "altered"}}
                invalid.append((resolution["refs"], {**proof, "evidence": altered}, "terminal wait result"))
                if kind == "publication_ci":
                    invalid.append(([event["id"], notice_id],
                                    {**proof, "evidence": self.result_evidence(notice_message, notice_detail)},
                                    "terminal wait result"))
                for refs, wrong_proof, error in invalid:
                    encoded = canonical(wrong_proof)
                    attempt = {**resolution, "refs": refs,
                               "body": {**resolution["body"], "proof": digest(encoded),
                                        "proof_bundle": encoded.decode()}}
                    with self.assertRaisesRegex(ConversionError, error):
                        replay_rows([*(r for r, _ in thread["events"]), attempt], self.schema,
                                    message_lookup=self.message_lookup)
                resolved = replay()
                self.assertEqual((resolved["item"]["status"], resolved["item"]["rev"]), ("open", 3))
                self.assertEqual(resolved["item"]["wait_resolution"], proof)
                self.assertNotIn("wait", resolved["item"])
                self.wake.unlink(missing_ok=True)
                self.assertEqual(process_ack(self.queues, ack_id, wait_event_lookup={event["id"]: event}.get),
                                 "removed")
                self.assertNotIn("body", self.message_lookup(row["id"]))
                self.assertEqual(replay(), resolved)  # exact proof survives result retirement
                self.assertEqual(schedule(facts), [])
                self.assertFalse(self.wake.exists())

    def test_resolution_cannot_use_a_result_before_its_delivery_even_after_removal(self):
        wait, _, detail = self.fixture_wait("ci")
        item, thread = self.declare(wait)
        wait_event = thread["events"][-1][0]
        deliver_at = "2026-01-01T00:02:00+00:00"
        result = build_result("ci", wait_event, holder=WORKER, observed_at=STAMP, detail=detail)
        row = self.queues.append(QUEUE, actor="host", **result, deliver_at=deliver_at, now=STAMP)
        proof = canonical({"wait_rev": item["rev"], "wait_digest": digest(canonical(wait)),
                           "evidence": self.result_evidence(row, detail)})
        transition = {"kind": "transition", "item": item["id"], "title": item["title"],
                      "status": "open", "rev": item["rev"] + 1, "holder": WORKER,
                      "reason": WAIT_RESOLUTION_REASON, "proof": digest(proof),
                      "proof_bundle": proof.decode()}
        self.queues.append("work", transition, WORKER, refs=[wait_event["id"], row["id"]], now=STAMP)

        replay_before_due = partial(
            self.thread, item["id"],
            message_lookup=partial(self.queues.message, actor="operator", now=STAMP, no_recovery=True),
        )
        replay_after_due = partial(
            self.thread, item["id"],
            message_lookup=partial(self.queues.message, actor="operator",
                                   now="2026-01-01T00:03:00+00:00", no_recovery=True),
        )
        with self.assertRaisesRegex(ConversionError, "fact source is unavailable"):
            replay_before_due()
        with self.assertRaisesRegex(ConversionError, "not available by the resolution"):
            replay_after_due()

        tombstone = self.queues.remove(row["id"], "host", now=STAMP)
        self.assertEqual(tombstone["removed"]["binding"]["deliver_at"], deliver_at)
        for replay in (replay_before_due, replay_after_due):
            with self.assertRaisesRegex(ConversionError, "not available by the resolution"):
                replay()

        # Delayed results remain usable once their scheduled time precedes the
        # resolution event, even when the result is later retained as a tombstone.
        late_wait, _, late_detail = self.fixture_wait("ci")
        late_item, late_thread = self.declare(late_wait, key="after-delivery")
        late_event = late_thread["events"][-1][0]
        late_delivery = "2999-01-01T00:02:00+00:00"
        late_resolution = "3000-01-01T00:00:00+00:00"
        late_result = build_result("ci", late_event, holder=WORKER, observed_at=STAMP, detail=late_detail)
        late_row = self.queues.append(QUEUE, actor="host", **late_result, deliver_at=late_delivery,
                                      now="2998-01-01T00:00:00+00:00")
        late_proof = canonical({"wait_rev": late_item["rev"],
                                "wait_digest": digest(canonical(late_wait)),
                                "evidence": self.result_evidence(late_row, late_detail)})
        late_transition = {"kind": "transition", "item": late_item["id"],
                           "title": late_item["title"], "status": "open",
                           "rev": late_item["rev"] + 1, "holder": WORKER,
                           "reason": WAIT_RESOLUTION_REASON, "proof": digest(late_proof),
                           "proof_bundle": late_proof.decode()}
        self.queues.append("work", late_transition, WORKER,
                           refs=[late_event["id"], late_row["id"]], now=late_resolution)
        self.queues.remove(late_row["id"], "host", now=late_resolution)
        late_lookup = partial(self.queues.message, actor="operator", now=late_resolution,
                              no_recovery=True)
        resolved = self.thread(late_item["id"], message_lookup=late_lookup)
        self.assertEqual(resolved["item"]["status"], "open")

    def test_advanced_schedule_reuses_first_source_and_reaches_later_candidate(self):
        later_wait, later_facts, _ = self.fixture_wait("ci")
        for kind, notice in (("ci", False), ("publication_ci", True), ("publication_ci", False),
                             ("proposal_merged", False)):
            with self.subTest(kind=kind, notice=notice):
                wait, facts, _ = self.fixture_wait(kind)
                # Catalog replay visits the newest candidate first. The older
                # candidate has no available facts until the second pass.
                later, later_thread = self.declare(later_wait, catalog=True, key=(kind, notice, "later"))
                item, thread = self.declare(wait, catalog=True, key=(kind, notice))
                initial = {item["id"]: (self.receipt["publication_id"], None if notice else facts)}
                first, = self.schedule(lambda mid, _: initial.get(mid))
                detail = validate_result(first, thread["events"][-1][0], holder=WORKER)
                record_id, record_digest = detail["record_id"], detail["record_digest"]
                envelope, _ = self.shared.get(record_id, expected_digest=record_digest)
                stamp = self.receipt.get("recorded_at", STAMP) if notice else STAMP
                self.assertEqual(envelope["created_at"], STAMP)
                self.assertEqual(first["body"]["observed_at"], stamp)
                if kind != "proposal_merged":
                    self.assertEqual(envelope["payload"]["observed_at"], stamp)
                receipt = self.shared.root / self.shared._receipt_name("worker", record_id)
                first_ack = receipt.read_bytes()
                self.wake.unlink()

                def observe(mid, _):
                    if mid == later["id"]:
                        self.assertFalse(self.wake.exists())  # replay of the first row did not wake again
                        return self.receipt["publication_id"], later_facts
                    return initial.get(mid)

                with patch.object(self.shared, "put", wraps=self.shared.put) as put:
                    repeated, new = self.schedule(observe, observed_at=LATER, limit=1)
                self.assertEqual(put.call_count, 1)  # only the later candidate creates source evidence
                self.assertEqual(repeated, first)
                self.assertEqual(self.shared.get(record_id), (envelope, record_digest))
                self.assertEqual(receipt.read_bytes(), first_ack)
                self.assertEqual((new["seq"], new["body"]["work_item"], new["body"]["observed_at"]),
                                 (first["seq"] + 1, later["id"], LATER))
                self.assertTrue(self.wake.exists())
                self.assertEqual(self.thread(item["id"]), thread)
                self.assertEqual(self.thread(later["id"]), later_thread)

    def test_advanced_schedule_recovers_a_source_written_before_guarded_handoff(self):
        for kind in ("ci", "proposal_merged"):
            with self.subTest(kind=kind):
                wait, facts, _ = self.fixture_wait(kind)
                item, thread = self.declare(wait, catalog=True)
                event = thread["events"][-1][0]

                def observe(mid, _):
                    return (self.receipt["publication_id"], facts) if mid == item["id"] else None

                with (patch.object(self.queues, "append", side_effect=OSError("handoff interrupted")),
                      patch.object(self.shared, "put", wraps=self.shared.put) as put,
                      patch.object(self.shared, "acknowledge", wraps=self.shared.acknowledge) as ack):
                    with self.assertRaisesRegex(OSError, "handoff interrupted"):
                        self.schedule(observe)
                    ack.assert_not_called()
                record_id = put.call_args.args[0]["id"]
                envelope, computed = self.shared.get(record_id)
                self.assertFalse(self.shared.received("worker", record_id, computed))
                self.assertFalse(self.wake.exists())
                head = self.queues.read(QUEUE, "host", cursor=0)["head"]
                acknowledge = self.shared.acknowledge
                with patch.object(self.queues, "append", wraps=self.queues.append) as append:
                    def ack_after_handoff(role, selections, *, manifest):
                        append.assert_called_once()
                        args, kwargs = append.call_args
                        self.assertEqual(args, (QUEUE,))
                        self.assertEqual(kwargs["_expected_tail"], ("work", event["id"]))
                        self.assertEqual(kwargs["_expected_ref"], ("work", digest(canonical(event["body"])),
                                                                   digest(canonical(event["refs"]))))
                        self.assertEqual(self.message_lookup(kwargs["id"])["body"], kwargs["body"])
                        self.assertFalse(self.shared.received("worker", record_id, computed))
                        return acknowledge(role, selections, manifest=manifest)

                    with patch.object(self.shared, "acknowledge", side_effect=ack_after_handoff) as ack:
                        row, = self.schedule(observe, observed_at=LATER)
                        ack.assert_called_once()
                detail = validate_result(row, event, holder=WORKER)
                self.assertEqual((row["seq"], row["body"]["observed_at"]), (head + 1, STAMP))
                self.assertEqual((detail["record_id"], detail["record_digest"]), (record_id, computed))
                self.assertEqual(self.shared.get(record_id), (envelope, computed))
                self.assertTrue(self.shared.received("worker", record_id, computed))
                self.assertTrue(self.wake.exists())
                self.assertEqual(self.thread(item["id"]), thread)

    def test_advanced_schedule_refuses_corrupt_or_misbound_existing_source(self):
        wait, facts, _ = self.fixture_wait("ci")
        item, thread = self.declare(wait, catalog=True)
        observe = lambda *_: (self.receipt["publication_id"], facts)
        row, = self.schedule(observe)
        detail = validate_result(row, thread["events"][-1][0], holder=WORKER)
        record_id, computed = detail["record_id"], detail["record_digest"]
        envelope, _ = self.shared.get(record_id, expected_digest=computed)
        path = self.shared.root / self.shared.record_name(record_id)
        self.wake.unlink()
        changed_facts = {**envelope["payload"], "checks": [
            {**entry, "run": "another-run"} for entry in envelope["payload"]["checks"]]}
        for error, damaged in (("Corrupt shared record", b"{"),
                               ("immutable source record", canonical({**envelope, "payload": changed_facts})),
                               ("receipt binding mismatch", canonical({**envelope, "created_at": LATER}))):
            with self.subTest(error=error):
                path.write_bytes(damaged)  # simulate corrupt fixture storage, not a producer write
                with (patch.object(self.shared, "put", wraps=self.shared.put) as put,
                      patch.object(self.shared, "acknowledge", wraps=self.shared.acknowledge) as ack):
                    with self.assertRaisesRegex((Denied, ValueError), error):
                        self.schedule(observe, observed_at=LATER)
                put.assert_not_called()
                ack.assert_not_called()
                self.assertEqual(path.read_bytes(), damaged)
                self.assertFalse(self.wake.exists())
                self.assertEqual(self.queues.read(QUEUE, "host", cursor=0)["head"], row["seq"])
                self.assertEqual(self.thread(item["id"]), thread)

    def test_schedule_only_reads_current_receipt_waits_of_verified_active_candidates(self):
        wait, facts, _ = self.fixture_wait("ci")
        active = [self.declare(wait, catalog=True, key=key) for key in ("first", "second")]
        self.declare(wait, key="unlisted")
        self.declare({"kind": "queue", "queue": "notices"}, catalog=True)
        stale, thread = self.declare(wait, catalog=True, key="stale")
        tail = thread["events"][-1][0]["id"]
        closed = {"item": stale["id"], "title": stale["title"], "rev": 3, "status": "dropped", "reason": "Obsolete"}
        self.queues.append("work", {**closed, "kind": "transition"}, WORKER, refs=[tail])
        read = []

        def observe(item_id, current_wait):
            read.append((item_id, current_wait))
            return self.receipt["publication_id"], facts

        rows = self.schedule(observe, limit=1)  # require complete multi-page catalog discovery
        self.assertCountEqual(read, [(item["id"], wait) for item, _ in active])
        self.assertCountEqual([(row["body"]["work_item"], row["refs"]) for row in rows],
                              [(item["id"], [t["events"][-1][0]["id"]]) for item, t in active])

    def test_schedule_fails_closed_before_observing_when_catalog_or_thread_is_incomplete(self):
        wait, _, _ = self.fixture_wait("ci")
        item, thread = self.declare(wait, catalog=True)
        orphan = "wi_" + "f" * 32
        self.candidate(orphan, "e" * 32)
        self.wake.unlink(missing_ok=True)

        observe = Mock(side_effect=AssertionError("unexpected fixture read"))
        with patch.object(self.shared, "put", side_effect=AssertionError("unexpected source")):
            with self.assertRaisesRegex(ConversionError, "catalog query exceeds 1 pages"):
                self.schedule(observe, limit=1, page_limit=1)
            with self.assertRaisesRegex(ConversionError, "incomplete catalog evidence.*missing_work"):
                self.schedule(observe)
            tail = thread["events"][-1][0]["id"]
            self.queues.append("work", {"kind": "transition", "item": item["id"], "title": item["title"],
                                       "rev": 3, "status": "blocked", "holder": WORKER,
                                       "smoke_refs": ["f" * 32]}, WORKER, refs=[tail])
            self.wake.unlink(missing_ok=True)
            with self.assertRaisesRegex(ConversionError, "missing its same-revision wait"):
                self.schedule(observe)
        self.assertFalse(self.wake.exists())
        for queue in (QUEUE, ACK_QUEUE):
            self.assertEqual(self.queues.read(queue, "host", cursor=0)["head"], 0)

    def test_schedule_does_not_retarget_observation_to_a_new_wait_with_the_same_pins(self):
        wait, facts, _ = self.fixture_wait("ci")
        item, thread = self.declare(wait, catalog=True)
        event, _ = thread["events"][-1]

        replacement_wait = {**wait, "checks": ["lint"]}

        def advance(item_id, current_wait):
            self.assertEqual((item_id, current_wait), (item["id"], wait))
            body = {"item": item_id, "title": item["title"], "rev": 3, "status": "blocked", "holder": WORKER}
            transition = self.queues.append("work", {**body, "kind": "transition"}, WORKER, refs=[event["id"]])
            self.queues.append("work", {**body, "kind": "wait", "body": canonical(replacement_wait).decode()}, WORKER,
                               refs=[transition["id"]])
            self.wake.unlink(missing_ok=True)
            return self.receipt["publication_id"], facts

        with patch.object(self.shared, "put", side_effect=AssertionError("unexpected source")):
            self.assertEqual(self.schedule(advance), [])
        self.assertEqual(self.thread(item["id"])["item"]["rev"], 3)
        self.assertEqual(self.thread(item["id"])["item"]["wait"], replacement_wait)
        self.assertFalse(self.wake.exists())
        self.assertEqual(self.queues.read(QUEUE, "host", cursor=0)["head"], 0)

        def observe_replacement(item_id, current_wait):
            self.assertEqual((item_id, current_wait), (item["id"], replacement_wait))
            return self.receipt["publication_id"], facts

        row, = self.schedule(observe_replacement)
        self.assertEqual(row["body"]["wait_rev"], 3)

    def test_fixture_pins_and_completeness_precede_source_write(self):
        for kind in ("ci", "publication_ci", "proposal_merged"):
            with self.subTest(kind=kind), patch.object(self.shared, "put", wraps=self.shared.put) as put:
                wait, facts, _ = self.fixture_wait(kind)
                item, thread = self.declare(wait)
                self.assertIsNone(self.admit(item, {**facts, "complete": False, "cursor": "more"}))
                wrong_receipt = {**self.receipt, "publication_id": "e" * 64}
                if kind == "proposal_merged":
                    row, = facts["proposals"]
                    for endpoint in ("head", "base"):
                        moved = {**row, endpoint: {**row[endpoint], "sha": "e" * 40}}
                        self.assertIsNone(self.admit(item, {**facts, "proposals": [moved]}))
                    self.assertIsNone(self.admit(item, facts, receipt=wrong_receipt))
                else:
                    other, unit, lint = facts["checks"]
                    for checks in ([other, unit], [unit, lint, lint], [unit, {**lint, "sha": "f" * 40}]):
                        self.assertIsNone(self.admit(item, {**facts, "checks": checks}))
                    for key, value in (("branch", "other-branch"), ("sha", "e" * 40)):
                        self.assertIsNone(self.admit(item, {**facts, key: value}))
                    if kind == "ci":
                        self.assertIsNone(self.admit(item, facts, receipt=wrong_receipt))
                    else:
                        with self.assertRaisesRegex(ValueError, "exact wait snapshot receipt"):
                            self.admit(item, facts, receipt={**wrong_receipt, "snapshot_id": "f" * 64})
                put.assert_not_called()
                self.assertFalse(self.wake.exists())
                self.assertEqual(self.thread(item["id"]), thread)
        self.assertEqual(self.queues.read(QUEUE, "host", cursor=0)["head"], 0)

    def test_source_is_verified_against_the_immutable_record_before_handoff(self):
        wait, facts, _ = self.fixture_wait("ci")
        item, thread = self.declare(wait)
        put, get = self.shared.put, self.shared.get
        source = []

        def remember(envelope, *, writer):
            computed = put(envelope, writer=writer)
            source.extend([envelope["id"], computed])
            return computed

        def changed(record_id, *, expected_digest=None):
            envelope, computed = get(record_id, expected_digest=expected_digest)
            if source:
                envelope["payload"]["conclusion"] = "success"
            return envelope, computed

        with (patch.object(self.shared, "put", side_effect=remember),
              patch.object(self.shared, "get", side_effect=changed)):
            with self.assertRaisesRegex(ValueError, "immutable source record"):
                self.admit(item, facts)
        self.assertFalse(self.shared.received("worker", *source))
        self.assertFalse(self.wake.exists())
        self.assertEqual(self.queues.read(QUEUE, "host", cursor=0)["head"], 0)
        self.assertIsNotNone(self.admit(item, facts))
        self.assertTrue(self.shared.received("worker", *source))
        self.assertEqual(self.thread(item["id"]), thread)

    def test_wait_advancing_after_fixture_source_write_cannot_wake_worker(self):
        wait, facts, _ = self.fixture_wait("ci")
        item, thread = self.declare(wait)
        event, _ = thread["events"][-1]
        put = self.shared.put
        source = []

        def advance(envelope, *, writer):
            computed = put(envelope, writer=writer)
            source.extend([envelope["id"], computed])
            self.queues.append("work", {"kind": "transition", "item": item["id"], "title": item["title"],
                                       "rev": 3, "status": "doing", "holder": WORKER}, WORKER, refs=[event["id"]])
            self.wake.unlink(missing_ok=True)
            return computed

        with patch.object(self.shared, "put", side_effect=advance):
            self.assertIsNone(self.admit(item, facts))
        self.assertTrue(self.shared.received("worker", *source))  # exact superseded source only
        self.assertEqual(self.thread(item["id"])["item"]["rev"], 3)
        self.assertFalse(self.wake.exists())
        for queue in (QUEUE, ACK_QUEUE):
            self.assertEqual(self.queues.read(queue, "host", cursor=0)["head"], 0)


class ConvertedQueueReceiptWaitTests(DeclaredWorkQueues, Fixture):
    """Verify exact sealed-wait handoffs without changing runtime authority."""

    def declared_vcs_overrides(self):
        return {"ci_branch": "published", "poll_enabled": True, "poll_proposals_enabled": True,
                "command": ["configured-adapter"], "observation_queue": "proposals"}

    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        snapshot = self.project.snapshots.get()
        publication = Publication(
            self.project.root, "a" * 40, snapshot["code_digest"], "published", "push",
            projection=public_source_identity(snapshot["files"]))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        self.receipt = publication.complete(
            intent, SHA, snapshot_id=snapshot["id"], snapshots=self.project.snapshots)
        self.shared = SharedRecords(self.root / "source-fixtures", {
            "ci.wait": KindPolicy(frozenset({"host.ci"}), ci_waits._validate_record),
            "proposal.wait": KindPolicy(frozenset({"host.vcs"}), proposal_waits._validate, maximum=8192),
        })
        self.message_lookup = partial(self.queues.message, actor="host")
        self.proposal_state = {}

    def _wait_input(self, kind):
        publication_id = self.receipt["publication_id"]
        if kind == "ci":
            return {"kind": kind, "publication_id": publication_id, "checks": ["lint", "unit"]}
        if kind == "publication_ci":
            return {"kind": kind, "snapshot_id": self.receipt["snapshot_id"],
                    "checks": ["lint", "unit"]}

        row = {"id": "forge:owner/repo#1", "state": "open", "draft": False,
               "head": {"repo": "owner/repo", "ref": "refs/heads/published", "sha": SHA},
               "base": {"repo": "owner/repo", "ref": "refs/heads/main", "sha": "d" * 40}}
        polled = poll_proposals(
            self.config, self.project, self.proposal_state, now=1000, interval=15,
            reader=Mock(return_value={"proposals": [row], "complete": True}))
        self.assertTrue(polled["ok"], polled)
        return {"kind": kind, "publication_id": publication_id, "proposal_id": row["id"]}

    def _facts(self, kind, wait):
        if kind == "proposal_merged":
            proposal = {"id": wait["proposal_id"], "state": "merged", "draft": False,
                        "head": wait["head"], "base": wait["base"]}
            return {"complete": True, "proposals": [proposal]}
        checks = [{"check": name, "sha": SHA, "state": "failure", "run": f"run-{name}"}
                  for name in wait["checks"]]
        return {"complete": True, "branch": "published", "sha": SHA,
                "checks": [{"check": "unrequested", "sha": SHA, "state": "success",
                            "run": "run-unrequested"}, *reversed(checks)]}

    def _sealed_thread_and_candidate(self, item):
        state = dict(item=item["id"], title=item["title"])
        messages = archive_rows([
            dict(state, kind="item", rev=1, status="open", created_at=item["created_at"]),
            dict(state, kind="transition", rev=2, status="blocked", holder=WORKER),
            dict(state, kind="wait", rev=2, status="blocked", body=canonical(item["wait"]).decode()),
        ])
        for message in messages:
            self.queues.append("work", message["body"], "host",
                               refs=message.get("refs", []), id=message["id"])
        thread = project_thread(self.query, item["id"], self.schema,
                                message_lookup=self.message_lookup)
        self.assertEqual(thread["item"]["wait"], item["wait"])
        self.assertEqual(thread["seal_event"], messages[-1]["id"])
        candidate = existing_candidate_write(
            self.query, self.schema, item["id"], message_lookup=self.message_lookup)
        self.queues.append(CATALOG_QUEUE, candidate["body"], WORKER,
                           refs=candidate["refs"], id=candidate["id"])
        return thread

    def test_sealed_converted_waits_use_exact_archive_referrer(self):
        for kind in ("ci", "publication_ci", "proposal_merged"):
            with self.subTest(kind=kind):
                wait_input = self._wait_input(kind)
                seed = self.store.create(
                    actor="worker", idempotency_key=f"converted-{kind}",
                    title="Converted receipt wait", description="Queue-only integration fixture")
                item_id = seed["record"]["work_item"]["id"]
                self.store.transition(item_id, expected_rev=1, status="blocked", actor="worker",
                                      wait=wait_input)
                item = self.store.get(item_id)
                thread = self._sealed_thread_and_candidate(item)
                event = thread["events"][-1][0]
                facts = self._facts(kind, item["wait"])
                seen = []

                def observe(candidate_id, current_wait):
                    if candidate_id != item_id:
                        return None
                    seen.append((candidate_id, current_wait))
                    return self.receipt["publication_id"], facts

                with patch.object(Project, "work_items", create=True, new_callable=PropertyMock,
                                  side_effect=AssertionError("queue scheduler read protected work store")):
                    rows = schedule_receipt_waits(
                        self.query, self.schema, self.queues, read_observation=observe,
                        receipt_lookup=partial(Publication.read_receipt, self.project.root),
                        source_store=self.shared, observed_at=STAMP, snapshot_lookup=None)

                self.assertEqual(seen, [(item_id, item["wait"])])
                self.assertEqual(len(rows), 1)
                row, = rows
                self.assertEqual(row["refs"], [event["id"]])
                self.assertEqual(row["body"]["wait_event"], event["id"])
                detail = validate_result(row, event, holder=WORKER)
                self.assertEqual(row["body"]["kind"], "ci" if kind == "publication_ci" else kind)
                source_kind = "ci" if kind == "publication_ci" else kind
                record_id = "stage3-fixture-wait:" + digest(canonical([event["id"], source_kind]))[:32]
                envelope, record_digest = self.shared.get(record_id)
                self.assertEqual(detail["record_id"], record_id)
                self.assertEqual(detail["record_digest"], record_digest)
                self.assertEqual(envelope["subject"],
                                 {"work_item": item_id, "rev": item["rev"], "holder": "worker"})
                self.assertTrue(self.shared.received("worker", record_id, record_digest))
                self.assertFalse(self.queues.delivered(QUEUE, row["seq"], WORKER))
                self.assertEqual(self.queues.read(ACK_QUEUE, "host", cursor=0)["messages"], [])
                self.assertEqual(self.store.get(item_id), item)  # result admission is not work resolution
                self.assertEqual(project_thread(self.query, item_id, self.schema,
                                                message_lookup=self.message_lookup)["item"]["status"],
                                 "blocked")

    def test_sealed_wait_retry_recovers_result_before_source_receipt(self):
        wait_input = self._wait_input("ci")
        seed = self.store.create(
            actor="worker", idempotency_key="converted-ci-ack-retry",
            title="Converted receipt wait retry", description="Queue-only retry fixture")
        item_id = seed["record"]["work_item"]["id"]
        self.store.transition(item_id, expected_rev=1, status="blocked", actor="worker", wait=wait_input)
        item = self.store.get(item_id)
        thread = self._sealed_thread_and_candidate(item)
        event = thread["events"][-1][0]
        facts = self._facts("ci", item["wait"])

        def observe(candidate_id, current_wait):
            return (self.receipt["publication_id"], facts) if candidate_id == item_id else None

        acknowledge = self.shared.acknowledge
        attempts = []

        def fail_first_ack(*args, **kwargs):
            attempts.append(None)
            if len(attempts) == 1:
                raise OSError("simulated source receipt interruption")
            return acknowledge(*args, **kwargs)

        with patch.object(self.shared, "acknowledge", side_effect=fail_first_ack):
            with patch.object(Project, "work_items", create=True, new_callable=PropertyMock,
                              side_effect=AssertionError("queue scheduler read protected work store")):
                with self.assertRaisesRegex(OSError, "source receipt interruption"):
                    schedule_receipt_waits(
                        self.query, self.schema, self.queues, read_observation=observe,
                        receipt_lookup=partial(Publication.read_receipt, self.project.root),
                        source_store=self.shared, observed_at=STAMP, snapshot_lookup=None)
                record_id = "stage3-fixture-wait:" + digest(canonical([event["id"], "ci"]))[:32]
                _envelope, record_digest = self.shared.get(record_id)
                self.assertFalse(self.shared.received("worker", record_id, record_digest))
                rows = schedule_receipt_waits(
                    self.query, self.schema, self.queues, read_observation=observe,
                    receipt_lookup=partial(Publication.read_receipt, self.project.root),
                    source_store=self.shared, observed_at=STAMP, snapshot_lookup=None)

        self.assertEqual(len(rows), 1)
        row, = rows
        self.assertEqual(row["refs"], [event["id"]])
        self.assertTrue(self.shared.received("worker", record_id, record_digest))
        self.assertEqual(self.queues.read(QUEUE, "host", cursor=0)["head"], 1)
        self.assertEqual(self.queues.read(ACK_QUEUE, "host", cursor=0)["messages"], [])
        self.assertFalse(self.queues.delivered(QUEUE, row["seq"], WORKER))
        self.assertEqual(self.store.get(item_id), item)

    def test_concurrent_successor_blocks_a_stale_sealed_result(self):
        wait_input = self._wait_input("ci")
        seed = self.store.create(
            actor="worker", idempotency_key="converted-ci-race",
            title="Concurrent converted receipt wait", description="Queue-only race fixture")
        item_id = seed["record"]["work_item"]["id"]
        self.store.transition(item_id, expected_rev=1, status="blocked", actor="worker", wait=wait_input)
        item = self.store.get(item_id)
        thread = self._sealed_thread_and_candidate(item)
        event = thread["events"][-1][0]
        facts = self._facts("ci", item["wait"])
        observed = []

        def observe(candidate_id, current_wait):
            observed.append((candidate_id, current_wait))
            return self.receipt["publication_id"], facts

        original_append = self.queues.append
        advanced = []

        def race_append(queue, body, actor, **kwargs):
            if queue == QUEUE and not advanced:
                self.assertEqual(kwargs["_expected_referrers"],
                                 ("work", event["id"], (thread["seal_event"],)))
                successor = original_append(
                    "work", {"kind": "transition", "item": item_id, "title": item["title"],
                             "status": "doing", "rev": item["rev"] + 1, "holder": WORKER},
                    WORKER, refs=[event["id"]])
                advanced.append(successor)
            return original_append(queue, body, actor, **kwargs)

        with patch.object(self.queues, "append", side_effect=race_append):
            with patch.object(Project, "work_items", create=True, new_callable=PropertyMock,
                              side_effect=AssertionError("queue scheduler read protected work store")):
                rows = schedule_receipt_waits(
                    self.query, self.schema, self.queues, read_observation=observe,
                    receipt_lookup=partial(Publication.read_receipt, self.project.root),
                    source_store=self.shared, observed_at=STAMP, snapshot_lookup=None)

        self.assertEqual(observed, [(item_id, item["wait"])])
        self.assertEqual(len(advanced), 1)
        self.assertEqual(rows, [])
        thread = project_thread(self.query, item_id, self.schema, message_lookup=self.message_lookup)
        self.assertEqual(thread["item"]["rev"], item["rev"] + 1)
        self.assertIsNone(thread["item"].get("wait"))
        self.assertIsNone(thread["seal_event"])
        record_id = "stage3-fixture-wait:" + digest(canonical([event["id"], "ci"]))[:32]
        _envelope, record_digest = self.shared.get(record_id)
        self.assertTrue(self.shared.received("worker", record_id, record_digest))
        self.assertEqual(self.queues.read(QUEUE, "host", cursor=0)["messages"], [])
        self.assertEqual(self.queues.read(ACK_QUEUE, "host", cursor=0)["messages"], [])
        self.assertEqual(self.store.get(item_id), item)
