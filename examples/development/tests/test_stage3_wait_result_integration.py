"""Replay real wait observations through the declared Stage-3 result and ack queues."""
from dataclasses import asdict, replace
from functools import partial
from pathlib import Path
import sys
import tomllib
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[3]
with patch.object(sys, "path", [str(ROOT / "tests"), str(ROOT),
                                str(Path(__file__).resolve().parents[1]), *sys.path]):
    from test_ci_waits import CiWaitFixture, SHA
    from examples.development.work_view import (
        ConversionError, WAIT_RESOLUTION_REASON, project as replay_rows, project_thread,
    )
    from examples.development.work_wait_results import (
        ACK_QUEUE, QUEUE, append_current_observation, build_result, mirror_current_observation, process_ack,
        read_current_results,
    )

from mizu import ci_waits, proposal_waits
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.kernel import parse_queues
from mizu.message_acks import Source
from mizu.project import Project
from mizu.publication import Publication
from mizu.vcs_proposal_poll import poll_proposals

WORKER = "role:worker"
STAMP = "2026-01-01T00:00:00+00:00"


class Stage3WaitResultIntegrationTests(CiWaitFixture):
    def setUp(self):
        super().setUp()
        example = Path(__file__).resolve().parents[1]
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
            self.assertEqual(self.queues.message(ack["id"], "host")["removed"]["by"], "host")
            tombstone = self.queues.message(row["id"], "host")
            self.assertNotIn("body", tombstone)
            self.assertEqual(tombstone["removed"]["binding"], {
                "author": "host", "body_digest": binding.body_digest, "refs_digest": binding.refs_digest,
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
