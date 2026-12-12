"""Registration and liveness replay only exact, non-consuming work queries."""
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch

from mizu.fs import canonical
from mizu.kernel import QueueStore, parse_queues
from mizu.kernel.queue_query import query_queue

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT),
                                str(Path(__file__).resolve().parent),
                                *sys.path]):
    import convert_work
    from work_completion_evidence import VERIFIED_SNAPSHOT
    from work_object_liveness import observe_object_wait
    from work_object_waits import ConversionError, check_object_wait_registration, exact_work_reader
    from work_wait_resolutions import build_object_wait_resolution
    from work_resolution_fixtures import append_sealed_waiter
    import work_lineage
    import work_view

QUEUES = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
WORKER = "role:worker"
WAITER, A, B, C = ("wi_" + key * 32 for key in "0abc")


def object_wait(item):
    return {"kind": "object_resolved", "subject": {"type": "work_item", "id": item}}


class _WorkQueueCase(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = QueueStore(self.root, parse_queues(QUEUES))
        self.appended = []
        self.lineage_appended = []
        self.reads = []

    def query(self, request, *, actor=WORKER):
        self.reads.append((request["queue"], request["query"].get("scope")))
        return query_queue(self.store, request["queue"], actor,
                           query=request["query"], cursor=request.get("cursor"))

    def assert_scopes(self, *expected):
        self.assertEqual(self.reads, [(queue, {"field": field, "value": value})
                                      for queue, field, value in expected])
        self.reads.clear()

    def assert_reads(self, *items):
        self.assert_scopes(*(("work", "body.item", item) for item in items))

    def snapshot_tree(self):
        return sorted((str(path.relative_to(self.root)), hashlib.sha256(path.read_bytes()).hexdigest())
                      for path in self.root.rglob("*") if path.is_file())

    def delivery_snapshot(self):
        principals = (WORKER, "operator", "host")
        return {(queue, row["seq"], principal): self.store.delivered(queue, row["seq"], principal)
                for queue, rows in (("work", self.appended), ("work_lineage", self.lineage_appended))
                for row in rows for principal in principals}

    def append(self, item, kind, rev, status, refs=(), **fields):
        row = self.store.append("work", {"item": item, "title": "Example", "kind": kind,
                                         "rev": rev, "status": status, **fields}, WORKER,
                                refs=list(refs))
        self.appended.append(row)
        return row["id"]

    def waiting(self, item, wait, *, status="blocked"):
        seed = self.append(item, "item", 1, "open")
        transition = self.append(item, "transition", 2, status, [seed], holder=WORKER)
        self.append(item, "wait", 2, status, [transition], body=json.dumps(wait))

    def close(self, item, status, **completion):
        # The live writer carries terminal completion in its transition event.
        seed = self.append(item, "item", 1, "open")
        return self.append(item, "transition", 2, status, [seed],
                           reason="Closed", **completion)

    def continued(self, item, target, *, edge=True):
        seed = self.append(item, "item", 1, "open")
        source_event = self.append(item, "transition", 2, "continued", [seed], reason="Continued")
        self.append(item, "completion", 2, "continued", [source_event], reason="Continued")
        target_event = self.append(target, "item", 1, "open")
        if edge:
            body = {"kind": "continuation", "source_item": item,
                    "source_event": source_event, "source_rev": 2,
                    "target_item": target, "target_event": target_event,
                    "target_rev": 1}
            row = self.store.append("work_lineage", body, WORKER,
                                    refs=[source_event, target_event],
                                    id=work_lineage.edge_id(item, source_event, target))
            self.lineage_appended.append(row)
        return source_event, target_event

    def archived_waiting(self, item, wait, *, sealed=False, holder=WORKER):
        if sealed:
            return append_sealed_waiter(self.store, item, wait, holder=holder)
        bodies = [
            {"kind": "item", "item": item, "rev": 1, "status": "open", "title": "Example"},
            {"kind": "transition", "item": item, "rev": 2, "status": "blocked",
             "title": "Example", "holder": holder, "reason": "Wait"},
            {"kind": "wait", "item": item, "rev": 2, "status": "blocked",
             "title": "Example", "body": json.dumps(wait)},
        ]
        events = []
        for body in bodies:
            links = [] if not events else [events[-1]["id"]]
            event_id = convert_work.legacy_chain_message_id(item, body["rev"], body["kind"])
            self.store.append("work", body, "host", refs=links, id=event_id)
            events.append({"id": event_id})
        return events[-1]["id"]



class ObjectWaitRegistrationTests(_WorkQueueCase):
    def check(self, target, *, max_hops=4):
        return check_object_wait_registration(self.query, WAITER, object_wait(target), SCHEMA, max_hops=max_hops)

    def test_acyclic_chain_at_exact_bound_ignores_unrelated_history(self):
        self.waiting(A, object_wait(B))
        self.waiting(B, object_wait(C))
        self.append(C, "item", 1, "open")
        self.append(WAITER, "wait", 1, "blocked", body="not JSON")  # not even a replayable thread
        self.assertEqual(self.check(A, max_hops=3), [A, B, C])
        self.assert_reads(A, B, C)

    def test_follows_held_doing_but_stops_at_other_wait(self):
        self.waiting(A, object_wait(WAITER), status="doing")
        self.waiting(B, {"kind": "code_change"})
        self.waiting(C, {"kind": "object_resolved",
                        "subject": {"type": "queue", "id": WAITER}})
        with self.assertRaisesRegex(ConversionError, "cycle"):
            self.check(A, max_hops=1)
        self.assert_reads(A)
        for item in (B, C):
            with self.subTest(item=item):
                self.assertEqual(self.check(item, max_hops=1), [item])
                self.assert_reads(item)

    def test_terminal_and_continued_targets_stop_after_exact_replay(self):
        self.close(A, "dropped")
        self.assertEqual(self.check(A, max_hops=1), [A])
        self.assert_reads(A)
        source_event, _ = self.continued(B, C)
        before_tree = self.snapshot_tree()
        before_delivery = self.delivery_snapshot()
        self.assertEqual(self.check(B, max_hops=1), [B])
        self.assert_scopes(("work", "body.item", B),
                           ("work_lineage", "body.source_event", source_event),
                           ("work", "body.item", C))
        self.assertEqual(self.snapshot_tree(), before_tree)
        self.assertEqual(self.delivery_snapshot(), before_delivery)

    def test_exact_reader_rejects_malformed_or_broader_queries(self):
        read = exact_work_reader(self.query)
        lineage_query = {"scope": {"field": "body.source_event", "value": "0" * 32},
                         "select": ["seq", "queue", "id", "author", "removed", "message"],
                         "limit": work_lineage.MAX_PAGE}
        work_query = {"scope": {"field": "body.item", "value": A},
                      "select": ["seq", "queue", "id", "author", "at", "removed", "message"],
                      "limit": work_view.MAX_ROWS}
        requests = (
            {"queue": "work_lineage", "query": {**lineage_query,
             "scope": {"field": "body.source_item", "value": A}}},
            {"queue": "work_lineage", "query": {**lineage_query,
             "scope": {"field": "body.source_event", "value": "g" * 32}}},
            {"queue": "work_lineage", "query": {**lineage_query, "where": {"op": "eq"}}},
            {"queue": "work_lineage", "query": {**lineage_query,
             "limit": work_lineage.MAX_PAGE + 1}},
            {"queue": "work_lineage", "query": {**lineage_query, "select": ["message"]}},
            {"queue": "other", "query": lineage_query},
            {"queue": "work", "query": {**work_query, "limit": work_view.MAX_ROWS + 1}},
        )
        for request in requests:
            with self.subTest(request=request), self.assertRaisesRegex(
                    ConversionError, "exact indexed replay query|exact work-item or lineage index"):
                read(request)
        self.assert_reads()

    def test_rejects_self_edge_without_reads(self):
        with self.assertRaisesRegex(ConversionError, "itself"):
            self.check(WAITER)
        self.assert_reads()

    def test_rejects_existing_cycle_and_chain_back_to_waiter(self):
        self.waiting(A, object_wait(B))
        self.waiting(B, object_wait(A))
        self.waiting(C, object_wait(WAITER))
        for target, reads in ((A, (A, B)), (C, (C,))):
            with self.subTest(target=target), self.assertRaisesRegex(ConversionError, "cycle"):
                self.check(target)
            self.assert_reads(*reads)

    def test_rejects_malformed_active_object_wait(self):
        self.waiting(A, {**object_wait(B), "legacy": True})
        with self.assertRaisesRegex(ConversionError, "malformed active object_resolved"):
            self.check(A)
        self.assert_reads(A)

    def test_rejects_missing_target_mid_chain(self):
        self.waiting(A, object_wait(B))
        with self.assertRaisesRegex(ConversionError, "target missing"):
            self.check(A)
        self.assert_reads(A, B)

    def test_refuses_malformed_and_removed_threads(self):
        seed = self.append(A, "item", 1, "open")
        self.append(A, "transition", 2, "blocked", [seed], holder=WORKER)
        removed = self.append(B, "item", 1, "open")
        self.store.remove(removed, "operator")
        for item, error in ((A, "missing its same-revision wait"), (B, "removed")):
            with self.subTest(item=item), self.assertRaisesRegex(ConversionError, error):
                self.check(item)
            self.assert_reads(item)

    def test_does_not_read_beyond_the_bound(self):
        self.waiting(A, object_wait(B))
        self.append(B, "item", 1, "open")
        with self.assertRaisesRegex(ConversionError, "traversal limit"):
            self.check(A, max_hops=1)
        self.assert_reads(A)

    def test_invalid_wait_and_bound_are_refused_before_reads(self):
        valid = object_wait(A)
        for wait in (None, {"kind": "code_change"}, {**valid, "extra": True},
                     {**valid, "subject": {**valid["subject"], "extra": True}},
                     {**valid, "subject": {"type": "queue", "id": A}}, object_wait("bad")):
            with self.subTest(wait=wait), self.assertRaisesRegex(ConversionError, "exact work-item subject"):
                check_object_wait_registration(self.query, WAITER, wait, SCHEMA, max_hops=1)
        for bound in (0, -1, False, True, 1.0, None):
            with self.subTest(bound=bound), self.assertRaisesRegex(ConversionError, "positive integer"):
                self.check(A, max_hops=bound)
        self.assert_reads()


class ObjectWaitLivenessTests(_WorkQueueCase):
    def observe(self, waiter=WAITER):
        return observe_object_wait(self.query, waiter, SCHEMA)

    def test_active_target_reads_only_exact_indexes_without_following_its_wait(self):
        self.append(C, "wait", 1, "blocked", body="not JSON")  # unrelated first row
        self.waiting(WAITER, object_wait(A))
        self.waiting(A, object_wait(C))
        with patch.object(self.store, "_message", wraps=self.store._message) as loads:
            self.assertEqual(self.observe(), {"status": "pending", "reason": "target_active"})
        self.assert_reads(WAITER, A)
        self.assertNotIn(("work", 1), [call.args for call in loads.call_args_list])

    def test_terminal_targets_are_due_but_a_reopened_target_is_pending(self):
        self.waiting(WAITER, object_wait(A))
        self.waiting(B, object_wait(C))
        bundle = canonical({"completion_policy": VERIFIED_SNAPSHOT})
        completion = self.close(A, "done", proof=hashlib.sha256(bundle).hexdigest(), proof_bundle=bundle.decode())
        self.close(C, "dropped")
        for waiter, target in ((WAITER, A), (B, C)):
            with self.subTest(target=target):
                self.assertEqual(self.observe(waiter), {"status": "due", "reason": "target_terminal"})
                self.assert_reads(waiter, target)
        self.append(A, "transition", 3, "open", [completion], reason="Challenge")
        self.assertEqual(self.observe(), {"status": "pending", "reason": "target_active"})
        self.assert_reads(WAITER, A)

    def test_empty_target_index_is_unknown(self):
        self.waiting(WAITER, object_wait(A))
        self.assertEqual(self.observe(), {"status": "unknown", "reason": "target_thread_absent"})
        self.assert_reads(WAITER, A)

    def test_refuses_absent_nonblocked_and_malformed_waiters_before_target_reads(self):
        self.waiting(A, object_wait(WAITER), status="doing")
        self.waiting(B, object_wait("bad"))
        self.waiting(C, {"kind": "code_change"})
        for waiter, error in ((WAITER, "thread absent"), (A, "not blocked"),
                              (B, "malformed active"), (C, "exact work-item subject")):
            with self.subTest(waiter=waiter), self.assertRaisesRegex(ConversionError, error):
                self.observe(waiter)
            self.assert_reads(waiter)

    def test_removed_target_is_not_an_empty_target_index(self):
        self.waiting(WAITER, object_wait(A))
        removed = self.append(A, "item", 1, "open")
        self.store.remove(removed, "operator")
        with self.assertRaisesRegex(ConversionError, "removed"):
            self.observe()
        self.assert_reads(WAITER, A)

    def test_unavailable_exact_query_fails_closed(self):
        self.waiting(WAITER, object_wait(A))
        self.append(A, "item", 1, "open")
        for unavailable, reads in ((WAITER, (WAITER,)), (A, (WAITER, A))):
            def query(request):
                actor = "ungranted" if request["query"]["scope"]["value"] == unavailable else WORKER
                return self.query(request, actor=actor)

            with self.subTest(unavailable=unavailable), self.assertRaisesRegex(ConversionError, "query unavailable"):
                observe_object_wait(query, WAITER, SCHEMA)
            self.assert_reads(*reads)

    def test_continued_target_is_pending_after_exact_lineage_replay(self):
        self.waiting(WAITER, object_wait(A))
        source_event, _ = self.continued(A, C)
        before_tree = self.snapshot_tree()
        before_delivery = self.delivery_snapshot()
        self.assertEqual(self.observe(), {"status": "pending", "reason": "target_active"})
        self.assert_scopes(("work", "body.item", WAITER),
                           ("work", "body.item", A),
                           ("work_lineage", "body.source_event", source_event),
                           ("work", "body.item", C))
        self.assertEqual(self.snapshot_tree(), before_tree)
        self.assertEqual(self.delivery_snapshot(), before_delivery)

    def test_missing_continuation_edge_remains_unproven(self):
        self.waiting(WAITER, object_wait(A))
        source_event, _ = self.continued(A, C, edge=False)
        with self.assertRaisesRegex(ConversionError, "no outgoing edge"):
            self.observe()
        self.assert_scopes(("work", "body.item", WAITER),
                           ("work", "body.item", A),
                           ("work_lineage", "body.source_event", source_event))

    def test_unavailable_continuation_query_remains_unproven(self):
        self.waiting(WAITER, object_wait(A))
        source_event, _ = self.continued(A, C)
        before_tree = self.snapshot_tree()
        before_delivery = self.delivery_snapshot()
        lineage_reads = []

        def query(request):
            if request["queue"] == "work_lineage":
                lineage_reads.append(request["query"]["scope"])
                raise PermissionError("not authorized")
            return self.query(request)

        with self.assertRaisesRegex(ConversionError, "query unavailable"):
            observe_object_wait(query, WAITER, SCHEMA)
        self.assert_scopes(("work", "body.item", WAITER), ("work", "body.item", A))
        self.assertEqual(lineage_reads, [{"field": "body.source_event", "value": source_event}])
        self.assertEqual(self.snapshot_tree(), before_tree)
        self.assertEqual(self.delivery_snapshot(), before_delivery)


class ObjectWaitResolutionTests(_WorkQueueCase):
    def build(self, waiter=WAITER):
        return build_object_wait_resolution(self.query, waiter, SCHEMA)

    def done_target(self, item=A):
        bundle = canonical({"completion_policy": VERIFIED_SNAPSHOT})
        return self.close(item, "done", proof=hashlib.sha256(bundle).hexdigest(),
                          proof_bundle=bundle.decode())

    def wait_event(self, waiter=WAITER):
        thread = work_view.project_thread(self.query, waiter, SCHEMA)
        self.reads.clear()
        return thread["events"][-1][0]["id"]

    def assert_resolution_replays(self, waiter=WAITER, target=A, state="done"):
        wait_event = self.wait_event(waiter)
        target_view = work_view.project_thread(self.query, target, SCHEMA)["item"]
        self.reads.clear()
        planned = self.build(waiter)
        self.assert_reads(waiter, target)
        body = planned["body"]
        bundle = json.loads(body["proof_bundle"])
        self.assertEqual(planned["refs"], [wait_event])
        self.assertEqual(body["kind"], "transition")
        self.assertEqual((body["item"], body["rev"], body["status"]), (waiter, 3, "open"))
        self.assertEqual((body["title"], body["holder"]), ("Example", WORKER))
        self.assertEqual(body["reason"], "mizu:wait-resolution-v1")
        self.assertEqual(canonical(bundle).decode(), body["proof_bundle"])
        self.assertEqual(hashlib.sha256(canonical(bundle)).hexdigest(), body["proof"])
        self.assertEqual(bundle["wait_rev"], 2)
        self.assertEqual(bundle["evidence"], {
            "event": target, "digest": work_view.terminal_digest_of(target_view),
            "rev": 2, "state": state})
        self.store.append("work", body, WORKER, refs=planned["refs"])
        view = work_view.project_thread(self.query, waiter, SCHEMA)["item"]
        self.assertEqual((view["status"], view["holder"]), ("open", WORKER))
        self.assertNotIn("wait", view)
        self.assertEqual(view["wait_resolution"], bundle)

    def test_done_target_resolution_replays_to_open(self):
        self.waiting(WAITER, object_wait(A))
        self.done_target()
        self.assert_resolution_replays()

    def test_dropped_target_resolution_replays_to_open(self):
        self.waiting(WAITER, object_wait(A))
        self.close(A, "dropped")
        self.assert_resolution_replays(state="dropped")

    def test_unsealed_archival_waiter_refuses_plan_and_stays_replayable(self):
        wait_id = self.archived_waiting(WAITER, object_wait(A))
        self.close(A, "dropped")
        before = work_view.project_thread(self.query, WAITER, SCHEMA)
        self.assertIsNone(before["seal_event"])
        self.assertEqual(before["events"][-1][0]["id"], wait_id)
        self.reads.clear()

        with self.assertRaisesRegex(ConversionError, "unsealed archival work view"):
            self.build()
        self.assert_reads(WAITER)
        after = work_view.project_thread(self.query, WAITER, SCHEMA)
        self.assertEqual((after["item"]["status"], after["item"]["rev"]), ("blocked", 2))
        self.assertEqual(after["events"][-1][0]["id"], wait_id)
        self.assertEqual(len(after["events"]), 3)

    def test_directly_sealed_archival_waiter_resolution_replays(self):
        self.archived_waiting(WAITER, object_wait(A), sealed=True)
        self.close(A, "dropped")
        before = work_view.project_thread(self.query, WAITER, SCHEMA)
        self.assertIsNotNone(before["seal_event"])
        self.reads.clear()
        self.assert_resolution_replays(state="dropped")

    def test_directly_sealed_non_worker_archival_waiter_refuses_plan(self):
        self.archived_waiting(WAITER, object_wait(A), sealed=True, holder="role:auditor")
        self.close(A, "dropped")
        before = work_view.project_thread(self.query, WAITER, SCHEMA)
        self.assertIsNotNone(before["seal_event"])
        self.assertEqual(before["item"]["holder"], "role:auditor")
        head = self.store._stored_head("work")
        self.reads.clear()

        with self.assertRaisesRegex(ConversionError, "holder to be role:worker"):
            self.build()
        self.assert_reads(WAITER)
        self.assertEqual(self.store._stored_head("work"), head)
        after = work_view.project_thread(self.query, WAITER, SCHEMA)["item"]
        self.assertEqual((after["status"], after["rev"], after["holder"]),
                         ("blocked", 2, "role:auditor"))

    def test_refuses_absent_nonblocked_and_nonobject_waiters_before_target_reads(self):
        self.waiting(A, object_wait(B), status="doing")
        self.waiting(C, {"kind": "code_change"})
        self.waiting(WAITER, {**object_wait(A), "legacy": True})
        for waiter, error in ((WAITER, "malformed active"), (A, "not blocked"),
                              (C, "exact work-item subject")):
            with self.subTest(waiter=waiter), self.assertRaisesRegex(ConversionError, error):
                self.build(waiter)
            self.assert_reads(waiter)
        absent = "wi_" + "d" * 32
        with self.assertRaisesRegex(ConversionError, "waiter thread absent"):
            self.build(absent)
        self.assert_reads(absent)

    def test_refuses_absent_active_and_reopened_targets(self):
        self.waiting(WAITER, object_wait(A))
        with self.assertRaisesRegex(ConversionError, "target thread absent"):
            self.build()
        self.assert_reads(WAITER, A)
        self.append(A, "item", 1, "open")
        with self.assertRaisesRegex(ConversionError, "not terminal"):
            self.build()
        self.assert_reads(WAITER, A)
        self.waiting(B, object_wait(C))
        completion = self.done_target(C)
        self.append(C, "transition", 3, "open", [completion], reason="Challenge")
        with self.assertRaisesRegex(ConversionError, "not terminal"):
            self.build(B)
        self.assert_reads(B, C)

    def test_build_is_read_only_and_a_second_resolution_refuses(self):
        self.waiting(WAITER, object_wait(A))
        self.done_target()
        planned = self.build()
        self.assert_reads(WAITER, A)
        view = work_view.project_thread(self.query, WAITER, SCHEMA)["item"]
        self.assertEqual((view["status"], view["holder"]), ("blocked", WORKER))
        self.assertIn("wait", view)
        self.store.append("work", planned["body"], WORKER, refs=planned["refs"])
        self.reads.clear()
        with self.assertRaisesRegex(ConversionError, "not blocked"):
            self.build()
        self.assert_reads(WAITER, A)  # Replay still follows the recorded resolution's target.
