"""Fixed-fence delivery pages over a real indexed work queue."""
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

from mizu.kernel import QueueStore, parse_queues

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from mizu_development import work_view
    from mizu_development.work_view import ConversionError

WORK = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]["work"]
WORKER = "role:worker"


class DeliveryWindow(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = QueueStore(self.root, parse_queues({"work": WORK}))

    def append(self, n, **kwargs):
        return self.store.append("work", {"item": f"wi_{n:032x}", "title": "Example",
                                          "kind": "item", "rev": 1, "status": "open"},
                                 WORKER, **kwargs)

    def window(self, cursor=None, limit=1):
        return work_view.global_delivery_audit_window_page(
            self.store, WORK["schema"], cursor=cursor, limit=limit)

    def test_deep_page_uses_only_scoped_replays_and_point_facts(self):
        ids = [self.append(i)["id"] for i in range(67)]
        self.store.record_delivery("work", 2, "operator", "fixture")
        delivery = self.root / "queues" / "work" / "delivery"

        def files():
            return {p: p.read_bytes() for p in delivery.rglob("*.json")}

        before = files()
        self.assertTrue(before)
        first = self.window(limit=64)
        self.assertTrue(first["has_more"])
        self.assertEqual([e["id"] for e in first["events"]], ids[3:])
        cursor = first["next_cursor"]
        with (patch.object(work_view, "query_queue", wraps=work_view.query_queue) as query,
              patch.object(self.store, "delivered", wraps=self.store.delivered) as point):
            last = self.window(cursor, 64)
            self.assertEqual(sum("scope" not in call.kwargs["query"] for call in query.call_args_list), 1)
            self.assertEqual(point.call_count, 6)
        self.assertEqual(last["view_at"], first["view_at"])
        self.assertTrue(last["window_complete"])
        self.assertFalse(last["source_coverage_proved"])
        self.assertEqual([e["id"] for e in last["events"]], ids[:3])
        self.assertEqual([e["delivered"] for e in last["events"]], [False, True, False])
        self.assertEqual(last["targets"], [{"target": WORKER, "events": [
            {**event, "delivered": True} for event in last["events"]]}])
        self.assertEqual(files(), before)
        appended = self.append(67)
        self.assertEqual(self.window(cursor, 64), last)
        delta = self.window(last["next_cursor"], 64)
        self.assertEqual([e["id"] for e in delta["events"]], [appended["id"]])
        self.assertEqual(self.window(delta["next_cursor"], 64)["events"], [])
        # Delivery facts are live, not part of the content generation.
        self.store.record_delivery("work", 1, "operator", "later")
        self.assertTrue(self.window(cursor, 64)["events"][0]["delivered"])

    def test_cursor_bound_to_mode_limit_targets_and_content(self):
        old = self.append(1)
        self.append(2)
        cursor = self.window()["next_cursor"]
        checkpoint = self.window(cursor)["next_cursor"]
        change = work_view.changes_page(lambda r: work_view._operator_query(self.store, r),
                                        WORK["schema"], limit=1)
        for bad in ("", "not-a-token", cursor[:-2], change["next_cursor"]):
            with self.subTest(bad=bad), self.assertRaises(ConversionError):
                self.window(bad)
        with self.assertRaisesRegex(ConversionError, "limit"):
            self.window(cursor, 2)
        other = {**WORK, "delivery_audit": {"operator": ["host"]}}
        with patch.object(self, "store", QueueStore(self.root, parse_queues({"work": other}))):
            for token in (cursor, checkpoint):
                with self.assertRaisesRegex(ConversionError, "target configuration"):
                    self.window(token)
        self.append(3, replaces=old["id"])
        for token in (cursor, checkpoint):
            with self.assertRaisesRegex(ConversionError, "generation"):
                self.window(token)

    def test_scanned_row_must_match_indexed_evidence(self):
        self.append(1)
        query = work_view.query_queue

        def inconsistent(*args, **kwargs):
            page = query(*args, **kwargs)
            if "scope" in kwargs["query"]:
                page["rows"][0]["message"]["body"]["title"] = "Different"
            return page

        with patch.object(work_view, "query_queue", inconsistent), self.assertRaisesRegex(
                ConversionError, "differs from its indexed thread"):
            self.window()

    def test_invalid_thread_aborts_before_any_fact_read(self):
        self.append(1)
        self.append(1)  # two valid individual seeds, not a valid thread
        self.append(2)
        with patch.object(self.store, "delivered") as point, self.assertRaises(ConversionError):
            self.window(limit=3)
        point.assert_not_called()
