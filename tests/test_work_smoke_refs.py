"""Differential tests for pre-cutover queue smoke-pin projection."""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import support  # noqa: F401  (puts src on the path)
from mizu import smoke_retention as retention
from mizu.errors import Denied
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore
from mizu_development.work_history import HISTORY_QUEUE, _HISTORY_DECL
from mizu_development.work_queue_store import QueueWorkStore
from test_work_view import ITEM_A, ITEM_B, QUEUES, SCHEMA, row

ROOT = Path(__file__).resolve().parents[1]
DEV = ROOT / "examples" / "development"
with patch("sys.path", [str(DEV), *sys.path]):
    from mizu_development import work_catalog
    from mizu_development import work_smoke_refs
    from mizu_development.work_records import canonical


class WorkSmokeReferenceProjection(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.data = Path(self.temp.name) / "data"
        (self.data / "validation").mkdir(parents=True)
        self.project = self.data / "projects" / "one"
        self.project.mkdir(parents=True)
        self.pairs = {}
        self.ids = {letter: letter * 32 for letter in "abcde"}
        for smoke_id in self.ids.values():
            retention.publish(self.data, smoke_id, {
                "status": "pass", "time": "2035-01-01T00:00:00+00:00",
                "result": {"synthetic": True},
            }, None)
            self.pairs[smoke_id] = retention.read_pair(
                retention.Metadata(self.data), smoke_id)
        queue_root = Path(self.temp.name) / "queues"
        queue_root.mkdir()
        self.queues = QueueStore(queue_root, parse_queues(QUEUES))
        self.next_seq = 1

    def message(self, identifier):
        try:
            return self.queues.message(identifier, "role:worker")
        except Denied as exc:
            if exc.args == (f"No message {identifier}",):
                return None
            raise

    def query(self, args):
        return query_queue(self.queues, args["queue"], "role:worker",
                           query=args["query"], cursor=args.get("cursor"))

    def write(self, request):
        return self.queues.append(request["queue"], request["body"], "role:worker",
                                  id=request["id"], refs=request["refs"])

    def event(self, kind, item, seq, **fields):
        raw = row(kind, item, 1 if kind == "item" else 2, seq, **fields)
        return {key: raw[key] for key in ("queue", "body", "id", "refs")}

    def seed(self, item, refs):
        seq = self.next_seq
        self.next_seq += 1
        source = self.event("item", item, seq, smoke_refs=refs)
        chunks, candidate, work = work_catalog.activation_writes(
            self.query, source, SCHEMA, message_lookup=self.message)
        for request in (*chunks, candidate, work):
            self.write(request)

    def append(self, kind, item, **fields):
        seq = self.next_seq
        self.next_seq += 1
        self.write(self.event(kind, item, seq, **fields))

    def queue_catalog(self):
        return work_catalog.project_catalog(
            self.query, SCHEMA, message_lookup=self.message)

    def source_refs(self):
        queues = {HISTORY_QUEUE: _HISTORY_DECL}
        store = QueueWorkStore(support.work_store_project(self.project, queues), queues=queues)
        other = store.create(idempotency_key="open", title="Open", actor="worker",
                     smoke_refs=[self.ids["a"], self.ids["b"]])["record"]["work_item"]
        blocked = store.create(idempotency_key="blocked", title="Blocked", actor="worker",
                               smoke_refs=[self.ids["b"], self.ids["c"]])["record"]["work_item"]
        store.transition(blocked["id"], expected_rev=1, status="blocked", actor="worker",
                         smoke_refs=[self.ids["b"], self.ids["c"]], wait={
                             "kind": "object_resolved", "subject": {"type": "work_item", "id": other["id"]},
                             "smoke_refs": [self.ids["c"], self.ids["d"]],
                         })
        dropped = store.create(idempotency_key="dropped", title="Dropped", actor="worker",
                               smoke_refs=[self.ids["e"]])["record"]["work_item"]
        store.transition(dropped["id"], expected_rev=1, status="dropped", actor="worker",
                         reason="No longer needed")
        count = [0]
        pins = retention.collect_refs(
            retention.Metadata(self.data), self.pairs, roots=[self.project], ref_count=count)
        return pins, count

    def test_projection_matches_store_collector_on_synthetic_histories(self):
        self.seed(ITEM_A, [self.ids["a"], self.ids["b"]])
        self.seed(ITEM_B, [self.ids["b"], self.ids["c"]])
        self.append("transition", ITEM_B, status="blocked", holder="role:worker",
                    smoke_refs=[self.ids["b"], self.ids["c"]])
        self.append("wait", ITEM_B, status="blocked", body=canonical({
            "kind": "object_resolved", "subject": {"type": "work_item", "id": ITEM_A},
            "smoke_refs": [self.ids["c"], self.ids["d"]],
        }).decode("utf-8"))
        dropped = "wi_" + "c" * 32
        self.seed(dropped, [self.ids["e"]])
        # A worker-authored live drop is terminal; no duplicate completion follows.
        self.append("transition", dropped, status="dropped", reason="No longer needed",
                    smoke_refs=[self.ids["e"]])

        catalog = self.queue_catalog()
        self.assertIsNone(catalog["item_filter"])
        self.assertFalse(catalog["coverage_incomplete"])
        self.assertEqual((len(catalog["active"]), len(catalog["stale"])), (2, 1))
        count = [0]
        queue_pins = work_smoke_refs.collect_refs(
            catalog, self.pairs, max_refs=16, ref_count=count)
        store_pins, store_count = self.source_refs()
        self.assertEqual(queue_pins, store_pins)
        self.assertEqual(queue_pins, {self.ids[key] for key in "abcd"})
        self.assertEqual(count, store_count)
        self.assertEqual(count, [6])  # Repeated refs across work and wait fields are charged.

    def test_filtered_catalog_cannot_supply_global_smoke_pins(self):
        self.seed(ITEM_A, [self.ids["a"]])
        self.seed(ITEM_B, [self.ids["b"]])

        global_catalog = self.queue_catalog()
        filtered = work_catalog.project_catalog(
            self.query, SCHEMA, item=ITEM_A, message_lookup=self.message)
        self.assertFalse(filtered["coverage_incomplete"])
        self.assertEqual(filtered["item_filter"], ITEM_A)
        self.assertEqual(len(filtered["active"]), 1)
        self.assertEqual(len(global_catalog["active"]), 2)
        self.assertEqual(
            work_smoke_refs.collect_refs(global_catalog, self.pairs, max_refs=8),
            {self.ids["a"], self.ids["b"]})
        with self.assertRaisesRegex(work_smoke_refs.ConversionError, "global unfiltered"):
            work_smoke_refs.collect_refs(filtered, self.pairs, max_refs=8)

    def test_incomplete_catalog_bad_refs_missing_pairs_and_budget_fail_closed(self):
        catalog = {"active": [{"view": {"status": "open",
                                          "smoke_refs": [self.ids["a"]]}}],
                   "stale": [], "incomplete": [], "coverage_incomplete": False,
                   "item_filter": None}
        with self.assertRaisesRegex(work_smoke_refs.ConversionError, "scope or shape"):
            work_smoke_refs.collect_refs(
                {key: value for key, value in catalog.items() if key != "item_filter"},
                self.pairs, max_refs=8)
        with self.assertRaisesRegex(work_smoke_refs.ConversionError, "coverage"):
            work_smoke_refs.collect_refs(
                {**catalog, "incomplete": [{"reason": "missing_work"}],
                 "coverage_incomplete": True}, self.pairs, max_refs=8)
        with self.assertRaisesRegex(work_smoke_refs.ConversionError, "smoke_refs"):
            work_smoke_refs.collect_refs(
                {**catalog, "active": [{"view": {"status": "open",
                                                    "smoke_refs": ["x" * 32]}}]},
                self.pairs, max_refs=8)
        counter = [0]
        with self.assertRaisesRegex(work_smoke_refs.ConversionError, "complete pair"):
            work_smoke_refs.collect_refs(catalog, {}, max_refs=8, ref_count=counter)
        self.assertEqual(counter, [1])
        mismatched = {self.ids["a"]: {"smoke_id": self.ids["b"]}}
        with self.assertRaisesRegex(work_smoke_refs.ConversionError, "complete pair"):
            work_smoke_refs.collect_refs(catalog, mismatched, max_refs=8)
        counter = [0]
        over_budget = {**catalog, "active": [{"view": {
            "status": "open", "smoke_refs": [self.ids["a"], self.ids["b"]]}}]}
        with self.assertRaisesRegex(work_smoke_refs.ConversionError, "bound"):
            work_smoke_refs.collect_refs(over_budget, self.pairs, max_refs=1,
                                         ref_count=counter)
        self.assertEqual(counter, [2])
        duplicate = {**catalog, "active": [{"view": {
            "status": "open", "smoke_refs": [self.ids["a"], self.ids["a"]]}}]}
        counter = [0]
        with self.assertRaisesRegex(work_smoke_refs.ConversionError, "smoke_refs"):
            work_smoke_refs.collect_refs(duplicate, self.pairs, max_refs=8,
                                         ref_count=counter)
        self.assertEqual(counter, [0])


if __name__ == "__main__":
    unittest.main()
