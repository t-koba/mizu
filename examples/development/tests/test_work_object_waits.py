"""The proposed-edge guard replays only exact, non-consuming work queries."""
import json
from pathlib import Path
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch

from mizu.kernel import QueueStore, parse_queues
from mizu.kernel.queue_query import query_queue

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from work_object_waits import ConversionError, check_object_wait_registration

QUEUES = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
WORKER = "role:worker"
WAITER, A, B, C = ("wi_" + key * 32 for key in "0abc")


def object_wait(item):
    return {"kind": "object_resolved", "subject": {"type": "work_item", "id": item}}


class ObjectWaitRegistrationTests(unittest.TestCase):
    def setUp(self):
        self.store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), parse_queues(QUEUES))
        self.reads = []

    def query(self, request):
        self.reads.append((request["queue"], request["query"].get("scope")))
        return query_queue(self.store, request["queue"], WORKER,
                           query=request["query"], cursor=request.get("cursor"))

    def assert_reads(self, *items):
        self.assertEqual(self.reads, [("work", {"field": "body.item", "value": item}) for item in items])
        self.reads.clear()

    def append(self, item, kind, rev, status, refs=(), **fields):
        return self.store.append("work", {"item": item, "title": "Example", "kind": kind,
                                          "rev": rev, "status": status, **fields}, WORKER, refs=list(refs))["id"]

    def waiting(self, item, wait, *, status="blocked"):
        seed = self.append(item, "item", 1, "open")
        transition = self.append(item, "transition", 2, status, [seed], holder=WORKER)
        self.append(item, "wait", 2, status, [transition], body=json.dumps(wait))

    def check(self, target, *, max_hops=4):
        return check_object_wait_registration(self.query, WAITER, object_wait(target), SCHEMA, max_hops=max_hops)

    def test_acyclic_chain_at_exact_bound_ignores_unrelated_history(self):
        self.waiting(A, object_wait(B))
        self.waiting(B, object_wait(C))
        self.append(C, "item", 1, "open")
        self.append(WAITER, "wait", 1, "blocked", body="not JSON")  # not even a replayable thread
        self.assertEqual(self.check(A, max_hops=3), [A, B, C])
        self.assert_reads(A, B, C)

    def test_stops_at_nonblocked_or_other_wait(self):
        self.waiting(A, object_wait(WAITER), status="doing")
        self.waiting(B, {"kind": "code_change"})
        self.waiting(C, {"kind": "object_resolved",
                        "subject": {"type": "queue", "id": WAITER}})
        for item in (A, B, C):
            with self.subTest(item=item):
                self.assertEqual(self.check(item, max_hops=1), [item])
                self.assert_reads(item)

    def test_terminal_target_stops_if_replay_stays_in_the_item_index(self):
        for item, status in ((A, "dropped"), (B, "continued")):
            seed = self.append(item, "item", 1, "open")
            close = self.append(item, "transition", 2, status, [seed], reason="Closed")
            self.append(item, "completion", 2, status, [close], reason="Closed")
        self.assertEqual(self.check(A, max_hops=1), [A])
        self.assert_reads(A)
        with self.assertRaisesRegex(ConversionError, "evidence outside the work-item index"):
            self.check(B)  # A continuation needs a proof from outside the work queue.
        self.assert_reads(B)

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
