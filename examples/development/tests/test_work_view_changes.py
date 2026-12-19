"""Queue-backed incremental current-work view (pre-cutover advisory).

Focused tests for ``work_view.changes_page``: single-page coalescing,
raw-row pagination with per-row scope latest checks, deterministic
retry/order, appends above the pinned fence, exact as-of-fence thread state,
retroactive removal/content-generation change while in progress and after a
completed checkpoint, gap/tombstone, delayed rows, malformed/unavailable
evidence, and bounded per-response cost. The store-backed
``mizu work-items --changes`` scan remains authoritative; this view is
page-local, advisory and establishes no parity.
"""
import datetime as dt
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

from mizu.kernel import QueueStore, parse_queues
from mizu.kernel.queue_query import query_queue

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from mizu_development import work_view
    from mizu_development.work_view import ConversionError

QUEUES = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
WORKER = "role:worker"
UNBOUND_DELIVERY = {"delivery_schema": 1, "delivery": "null\n"}
A = "wi_" + "a" * 32
B = "wi_" + "b" * 32
C = "wi_" + "c" * 32


class _ChangesCase(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = QueueStore(self.root, parse_queues(QUEUES))
        self.calls = 0
        self.rows_seen = 0
        self.requests = []

    def query(self, request, *, actor=WORKER):
        self.calls += 1
        self.requests.append(dict(request))
        page = query_queue(self.store, request["queue"], actor,
                           query=request["query"], cursor=request.get("cursor"))
        rows = page.get("rows")
        if isinstance(rows, list):
            self.rows_seen += len(rows)
        return page

    def reset_cost(self):
        self.calls = 0
        self.rows_seen = 0
        self.requests = []

    def append_item(self, item, **extra):
        row = self.store.append("work", {"item": item, "title": "Example",
                                         "kind": "item", "rev": 1,
                                         "status": "open", **extra},
                                WORKER, refs=[])
        return row

    def append_transition(self, item, rev, status, prev_id, **extra):
        row = self.store.append("work", {"item": item, "title": "Example",
                                         "kind": "transition", "rev": rev,
                                         "status": status, **UNBOUND_DELIVERY, **extra},
                                WORKER, refs=[prev_id])
        return row

    def changes(self, **kw):
        kw.setdefault("limit", 64)
        return work_view.changes_page(self.query, SCHEMA, **kw)

    def global_requests(self):
        return [r for r in self.requests if "scope" not in r.get("query", {})]

    def scope_requests(self):
        return [r for r in self.requests if "scope" in r.get("query", {})]

class CoalescingTests(_ChangesCase):
    def test_coalesces_to_latest_event_and_returns_current_state(self):
        s1 = self.append_item(A)
        self.append_item(B)
        self.append_transition(A, 2, "doing", s1["id"], holder=WORKER)
        out = self.changes(limit=64)
        self.assertEqual(out["fence"], 3)
        self.assertEqual(out["high_water"], 3)
        self.assertFalse(out["has_more"])
        self.assertTrue(out["window_complete"])
        self.assertNotIn("changed_in_window", out)
        self.assertNotIn("events", str(out["items"]))
        by_item = {e["item"]: e for e in out["items"]}
        self.assertEqual(set(by_item), {A, B})
        self.assertEqual([e["item"] for e in out["items"]], [A, B])
        self.assertEqual(by_item[A]["latest_seq"], 3)
        self.assertEqual(by_item[A]["current"]["status"], "doing")
        self.assertEqual(by_item[A]["current"]["rev"], 2)
        self.assertEqual(by_item[B]["latest_seq"], 2)
        self.assertEqual(by_item[B]["current"]["status"], "open")
        for entry in out["items"]:
            self.assertNotIn("events", entry)
            self.assertIn("item", entry)
            self.assertIn("current", entry)
            self.assertIn("latest_seq", entry)
        self.assertFalse(out["source_coverage_proved"])
        self.assertTrue(out["store_authoritative"])
        self.assertTrue(out["advisory"])
        self.assertTrue(out["pre_cutover"])
        self.assertEqual(out["coverage"], "bounded_window_page_only")
        # A live worker drop carries its completion inline; the next poll
        # includes that terminal state without a duplicate completion row.
        seed = self.append_item(C)
        self.append_transition(C, 2, "dropped", seed["id"], reason="Nope")
        out2 = self.changes(cursor=out["next_cursor"], limit=64)
        self.assertTrue(out2["window_complete"])
        self.assertFalse(out2["has_more"])
        self.assertEqual(len(out2["items"]), 1)
        self.assertEqual(out2["items"][0]["item"], C)
        self.assertEqual(out2["items"][0]["current"]["status"], "dropped")
        self.assertNotIn("events", out2["items"][0])

    def test_descending_order_and_zero_item_final_page(self):
        s1 = self.append_item(A)
        self.append_item(B)
        self.append_transition(A, 2, "doing", s1["id"], holder=WORKER)
        p1 = self.changes(limit=1)
        self.assertEqual(p1["fence"], 3)
        self.assertTrue(p1["has_more"])
        self.assertFalse(p1["window_complete"])
        self.assertNotIn("changed_in_window", p1)
        self.assertEqual([e["item"] for e in p1["items"]], [A])
        self.assertEqual(p1["items"][0]["latest_seq"], 3)
        p2 = self.changes(cursor=p1["next_cursor"], limit=1)
        self.assertEqual(p2["fence"], 3)
        self.assertTrue(p2["has_more"])
        self.assertFalse(p2["window_complete"])
        self.assertNotIn("changed_in_window", p2)
        self.assertEqual([e["item"] for e in p2["items"]], [B])
        self.assertEqual(p2["items"][0]["latest_seq"], 2)
        p3 = self.changes(cursor=p2["next_cursor"], limit=1)
        self.assertEqual(p3["fence"], 3)
        self.assertFalse(p3["has_more"])
        self.assertTrue(p3["window_complete"])
        self.assertEqual(p3["items"], [])
        seen = [e["item"] for e in p1["items"]] + [e["item"] for e in p2["items"]]
        self.assertEqual(seen, [A, B])
        self.assertEqual(len(set(seen)), 2)

    def test_intermediate_zero_item_page_keeps_has_more(self):
        s1 = self.append_item(A)
        s2 = self.append_transition(A, 2, "doing", s1["id"], holder=WORKER)
        self.append_transition(A, 3, "doing", s2["id"], holder=WORKER, body="Rechecked")
        self.append_item(B)
        # Window (0,4]: seq4 B, seq3 A latest, seq2/seq1 superseded.
        p1 = self.changes(limit=1)
        self.assertEqual([e["latest_seq"] for e in p1["items"]], [4])
        self.assertTrue(p1["has_more"])
        p2 = self.changes(cursor=p1["next_cursor"], limit=1)
        self.assertEqual([e["latest_seq"] for e in p2["items"]], [3])
        self.assertTrue(p2["has_more"])
        p3 = self.changes(cursor=p2["next_cursor"], limit=1)
        self.assertEqual(p3["items"], [])
        self.assertTrue(p3["has_more"])
        self.assertFalse(p3["window_complete"])
        p4 = self.changes(cursor=p3["next_cursor"], limit=1)
        self.assertEqual(p4["items"], [])
        self.assertFalse(p4["has_more"])
        self.assertTrue(p4["window_complete"])

class DeterministicRetryTests(_ChangesCase):
    def test_same_cursor_retries_return_identical_output(self):
        s1 = self.append_item(A)
        self.append_item(B)
        self.append_transition(A, 2, "doing", s1["id"], holder=WORKER)
        first = self.changes(limit=1)
        self.assertTrue(first["has_more"])
        self.assertFalse(first["window_complete"])
        # In-progress retries with the same cursor are byte-identical.
        second = self.changes(cursor=first["next_cursor"], limit=1)
        second_again = self.changes(cursor=first["next_cursor"], limit=1)
        self.assertEqual(second, second_again)
        self.assertTrue(second["has_more"])
        third = self.changes(cursor=second["next_cursor"], limit=1)
        third_again = self.changes(cursor=second["next_cursor"], limit=1)
        self.assertEqual(third, third_again)
        self.assertTrue(third["window_complete"])
        # Fresh polls pin a new view time, so only stable fields repeat.
        again = self.changes(cursor=None, limit=1)
        for key in ("after", "fence", "high_water", "generation", "items",
                    "has_more", "window_complete", "limit"):
            self.assertEqual(first[key], again[key])

    def test_in_progress_cursor_carries_native_continuation_and_limit(self):
        s1 = self.append_item(A)
        self.append_item(B)
        self.append_transition(A, 2, "doing", s1["id"], holder=WORKER)
        p1 = self.changes(limit=2)
        self.assertTrue(p1["has_more"])
        decoded = work_view._changes_cursor_decode(p1["next_cursor"])
        self.assertEqual(decoded["after"], 0)
        self.assertEqual(decoded["fence"], 3)
        self.assertIsNotNone(decoded["inner"])
        self.assertTrue(len(decoded["inner"]) >= 1)
        self.assertEqual(decoded["limit"], 2)
        self.assertEqual(decoded["last"], 2)
        self.assertEqual(p1["limit"], 2)
        # Resuming requires the same limit.
        with self.assertRaises(ConversionError):
            self.changes(cursor=p1["next_cursor"], limit=1)
        # Fresh polls repeat stable fields (view time may advance).
        p1b = self.changes(cursor=None, limit=2)
        for key in ("after", "fence", "high_water", "generation", "items",
                    "has_more", "window_complete", "limit"):
            self.assertEqual(p1[key], p1b[key])

    def test_invalid_cursors_fail_closed(self):
        self.append_item(A)
        out = self.changes(limit=64)
        for bad in ("", "not-a-cursor", out["next_cursor"][:-2] + "xx",
                    "eyJ2Ijo5OTl9"):
            with self.subTest(bad=bad):
                with self.assertRaises(ConversionError):
                    self.changes(cursor=bad, limit=64)
        decoded = work_view._changes_cursor_decode(out["next_cursor"])
        import base64
        from mizu.fs import canonical
        self.assertEqual(decoded["fence"], 0)
        self.assertIsNone(decoded["inner"])
        self.assertIsNone(decoded["view_at"])
        # Completed checkpoint must keep after==last, fence 0, no inner/view.
        for tampered in (dict(decoded, last=decoded["last"] + 1),
                         dict(decoded, inner="bogus"),
                         dict(decoded, view_at="2026-01-01T00:00:00+00:00"),
                         dict(decoded, limit=1)):
            raw = canonical(tampered)
            token = base64.urlsafe_b64encode(raw).decode("ascii")
            with self.subTest(tampered=tampered):
                with self.assertRaises(ConversionError):
                    self.changes(cursor=token, limit=64)
        # Old offset-shaped cursors are rejected.
        old = dict(decoded)
        old["offset"] = 0
        del old["limit"]
        raw = canonical(old)
        token = base64.urlsafe_b64encode(raw).decode("ascii")
        with self.assertRaises(ConversionError):
            self.changes(cursor=token, limit=64)

class FenceTests(_ChangesCase):
    def test_appends_above_pinned_fence_do_not_stale_page(self):
        seed = self.append_item(A)
        b_seed = self.append_item(B)
        self.append_transition(A, 2, "doing", seed["id"], holder=WORKER)
        p1 = self.changes(limit=1)
        self.assertEqual(p1["fence"], 3)
        self.assertTrue(p1["has_more"])
        self.assertFalse(p1["window_complete"])
        s4 = self.append_transition(B, 2, "doing", b_seed["id"], holder=WORKER)
        self.assertEqual(s4["seq"], 4)
        p2 = self.changes(cursor=p1["next_cursor"], limit=1)
        self.assertEqual(p2["fence"], 3)
        self.assertEqual([e["item"] for e in p2["items"]], [B])
        self.assertEqual(p2["items"][0]["latest_seq"], 2)
        self.assertEqual(p2["items"][0]["current"]["status"], "open")
        self.assertTrue(p2["has_more"])
        self.assertFalse(p2["window_complete"])
        p3 = self.changes(cursor=p2["next_cursor"], limit=1)
        self.assertEqual(p3["fence"], 3)
        self.assertEqual(p3["items"], [])
        self.assertFalse(p3["has_more"])
        self.assertTrue(p3["window_complete"])
        decoded = work_view._changes_cursor_decode(p3["next_cursor"])
        self.assertEqual(decoded["after"], 3)
        self.assertEqual(decoded["fence"], 0)
        self.assertIsNone(decoded["inner"])
        self.assertIsNone(decoded["view_at"])
        self.assertEqual(decoded["last"], 3)
        self.assertEqual(decoded["limit"], 1)
        p4 = self.changes(cursor=p3["next_cursor"], limit=1)
        self.assertEqual(p4["fence"], 4)
        self.assertTrue(p4["window_complete"])
        self.assertFalse(p4["has_more"])
        self.assertEqual(len(p4["items"]), 1)
        self.assertEqual(p4["items"][0]["item"], B)
        self.assertEqual(p4["items"][0]["latest_seq"], 4)
        self.assertEqual(p4["items"][0]["current"]["status"], "doing")

    def test_queue_replacement_is_refused_in_fresh_window(self):
        old = self.append_item(A)
        self.store.append("work", {
            "item": B, "title": "Revised", "kind": "item", "rev": 1, "status": "open"
        }, WORKER, refs=[], replaces=old["id"])
        with self.assertRaisesRegex(ConversionError, "queue-replaced"):
            self.changes(limit=64)

    def test_exact_as_of_fence_thread_state(self):
        s1 = self.append_item(A)
        self.append_item(B)
        p1 = self.changes(limit=64)
        self.assertEqual(p1["fence"], 2)
        self.assertTrue(p1["window_complete"])
        self.append_transition(A, 2, "doing", s1["id"], holder=WORKER)
        replayed = work_view._changes_replay_one(
            A, p1["fence"], p1["generation"], p1["view_at"], self.query, SCHEMA)
        self.assertEqual(replayed["item"]["status"], "open")
        self.assertEqual(replayed["item"]["rev"], 1)
        p2 = self.changes(cursor=p1["next_cursor"], limit=64)
        self.assertEqual(p2["fence"], 3)
        self.assertEqual(p2["items"][0]["current"]["status"], "doing")
        self.assertEqual(p2["items"][0]["latest_seq"], 3)


class RetroactiveChangeTests(_ChangesCase):
    def test_replacement_after_completed_checkpoint_fails_closed(self):
        old = self.append_item(A)
        out = self.changes(limit=64)
        self.store.append("work", {
            "item": B, "title": "Revised", "kind": "item", "rev": 1, "status": "open"
        }, WORKER, refs=[], replaces=old["id"])
        with self.assertRaisesRegex(ConversionError, "generation"):
            self.changes(cursor=out["next_cursor"], limit=64)

    def test_generation_change_after_completed_checkpoint_fails_closed(self):
        first = self.append_item(A)
        self.append_item(B)
        out = self.changes(limit=64)
        checkpoint = work_view._changes_cursor_decode(out["next_cursor"])
        self.assertEqual(checkpoint["fence"], 0)
        self.assertEqual(checkpoint["after"], 2)
        self.assertEqual(checkpoint["generation"], out["generation"])
        self.store.remove(first["id"], "operator")
        with self.assertRaisesRegex(ConversionError, "generation|removal|gap|tombstone"):
            self.changes(cursor=out["next_cursor"], limit=64)
        # A full resync also refuses the live tombstone instead of claiming
        # completeness from the remaining rows.
        with self.assertRaisesRegex(ConversionError, "removal|gap|tombstone"):
            self.changes(limit=64)

    def test_generation_change_stales_pinned_cursor_while_in_progress(self):
        removed = self.append_item(A)
        self.append_item(B)
        p1 = self.changes(limit=1)
        self.assertTrue(p1["has_more"])
        self.store.remove(removed["id"], "operator")
        with self.assertRaisesRegex(ConversionError, "generation|removal|gap|tombstone"):
            self.changes(cursor=p1["next_cursor"], limit=1)

    def test_gap_is_refused(self):
        first = self.append_item(A)
        missing = self.append_item(B)
        self.append_transition(A, 2, "doing", first["id"], holder=WORKER)
        msg_path = self.root / "queues" / "work" / "messages" / f"{missing['seq']:020d}.json"
        self.assertTrue(msg_path.exists())
        msg_path.unlink()
        with self.assertRaisesRegex(ConversionError, "gap|unavailable|missing|row"):
            self.changes(limit=64)

class DelayedRowTests(_ChangesCase):
    def test_future_deliver_at_is_refused(self):
        self.append_item(A)
        future = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)).isoformat()
        self.store.append("work", {"item": B, "title": "Example", "kind": "item",
                                   "rev": 1, "status": "open"},
                          WORKER, refs=[], deliver_at=future)
        with self.assertRaisesRegex(ConversionError, "pending|delayed|removal"):
            self.changes(limit=64)


class DelayedThreadTests(_ChangesCase):
    def test_thread_replay_rejects_rows_due_after_the_pinned_view(self):
        seed = self.append_item(A)
        start = dt.datetime.now(dt.timezone.utc).replace(microsecond=0) + dt.timedelta(seconds=1)
        deliver_at = (start + dt.timedelta(seconds=1)).isoformat()
        delayed = self.store.append("work", {"item": A, "title": "Example",
                                             "kind": "transition", "rev": 2,
                                             "status": "doing", **UNBOUND_DELIVERY,
                                             "holder": WORKER},
                                   WORKER, refs=[seed["id"]], deliver_at=deliver_at)
        self.append_transition(A, 3, "doing", delayed["id"], holder=WORKER)
        after_due = (start + dt.timedelta(seconds=2)).isoformat()
        # The global page is captured before the delay. Scope/thread replay
        # runs after it becomes due and must still refuse the changed view.
        with patch("mizu.kernel.queue_query.now",
                   side_effect=[start.isoformat(), after_due, after_due]):
            with self.assertRaisesRegex(ConversionError, "pinned view"):
                self.changes(limit=1)


class MalformedAndUnavailableTests(_ChangesCase):
    def test_transition_without_seed_is_refused(self):
        self.store.append("work", {"item": A, "title": "Example", "kind": "transition",
                                   "rev": 2, "status": "doing", **UNBOUND_DELIVERY,
                                   "holder": WORKER},
                          WORKER, refs=[])
        with self.assertRaisesRegex(ConversionError, "seed|malformed|transition"):
            self.changes(limit=64)

    def test_unavailable_queue_evidence_is_refused(self):
        self.append_item(A)
        def denied_query(request):
            from mizu.errors import Denied
            raise Denied("unavailable")
        with self.assertRaises(ConversionError):
            work_view.changes_page(denied_query, SCHEMA, limit=64)

    def test_malformed_scope_evidence_is_refused(self):
        self.append_item(A)
        self.append_item(B)

        def flaky(request):
            page = self.query(request)
            if "scope" in request.get("query", {}):
                page = dict(page)
                page["rows"] = [{"bad": True}]
            return page
        with self.assertRaises(ConversionError):
            work_view.changes_page(flaky, SCHEMA, limit=64)

    def test_scope_index_omission_fails_closed(self):
        self.append_item(A)
        with patch.object(work_view, "_changes_scope_latest_seq", return_value=0):
            with self.assertRaisesRegex(ConversionError, "omitted a scanned event"):
                self.changes(limit=1)


class BoundedReadsTests(_ChangesCase):
    def _seed_many(self, count):
        ids = []
        for i in range(count):
            item = "wi_%032x" % i
            row = self.store.append("work", {"item": item, "title": "Example",
                                             "kind": "item", "rev": 1, "status": "open"},
                                    WORKER, refs=[])
            ids.append((item, row))
        return ids

    def test_each_response_scans_at_most_limit_and_progresses(self):
        self._seed_many(5)
        self.append_item(A)
        self.append_item(B)
        # Each response scans at most two rows and advances the native cursor.
        cursor = None
        pages = 0
        seen_seqs = []
        while True:
            self.reset_cost()
            out = self.changes(cursor=cursor, limit=2)
            pages += 1
            self.assertLessEqual(out["limit"], 2)
            self.assertLessEqual(len(out["items"]), 2)
            # Exactly one bounded global page per response.
            g = self.global_requests()
            self.assertEqual(len(g), 1)
            first_global = g[0]
            self.assertEqual(first_global["query"]["limit"], 2)
            where = first_global["query"].get("where", {})
            self.assertEqual(where.get("op"), "and")
            args = where.get("args", [])
            self.assertIn("seq", str(args))
            # In-progress pages must pin the native continuation.
            if cursor is None:
                self.assertNotIn("cursor", first_global)
            else:
                self.assertIn("cursor", first_global)
                self.assertTrue(first_global["cursor"])
            decoded = work_view._changes_cursor_decode(out["next_cursor"])
            self.assertEqual(decoded["limit"], 2)
            if out["window_complete"]:
                self.assertFalse(out["has_more"])
                self.assertEqual(decoded["fence"], 0)
                self.assertIsNone(decoded["inner"])
                self.assertIsNone(decoded["view_at"])
                self.assertNotIn("changed_in_window", out)
                break
            else:
                self.assertTrue(out["has_more"])
                self.assertNotIn("changed_in_window", out)
                self.assertIsNotNone(decoded["inner"])
                self.assertTrue(len(decoded["inner"]) >= 1)
                self.assertEqual(decoded["fence"], out["fence"])
            for entry in out["items"]:
                seen_seqs.append(entry["latest_seq"])
            cursor = out["next_cursor"]
            self.assertLessEqual(pages, 10)
        # Raw scan progressed monotonically in descending seq order.
        self.assertTrue(pages >= 2)
        # No duplicate latest seqs across pages (scope probes prevent rescan).
        self.assertEqual(len(seen_seqs), len(set(seen_seqs)))

    def test_scope_probes_use_bounded_exact_item_index(self):
        self.append_item(A)
        self.append_item(B)
        self.reset_cost()
        out = self.changes(limit=1)
        probes = [r for r in self.scope_requests()
                  if r.get("query", {}).get("limit") == 1]
        self.assertTrue(len(probes) >= 1)
        for req in probes:
            q = req.get("query", {})
            self.assertIn("scope", q)
            self.assertEqual(q["scope"]["field"], "body.item")
            self.assertTrue(q["scope"]["value"])
            self.assertEqual(q["limit"], 1)
            where = q.get("where", {})
            self.assertEqual(where.get("op"), "and")
            self.assertIn("seq", str(where.get("args", [])))

    def test_window_cost_follows_delta_not_history(self):
        self._seed_many(8)
        base = self.changes(limit=64)
        base_cursor = base["next_cursor"]
        seed = self.append_item(A)
        self.append_item(B)
        self.append_transition(A, 2, "doing", seed["id"], holder=WORKER)
        self.reset_cost()
        delta_small = self.changes(cursor=base_cursor, limit=64)
        small_calls, small_rows = self.calls, self.rows_seen
        self.assertTrue(delta_small["window_complete"])
        self.assertLessEqual(len(delta_small["items"]), 64)
        self._seed_many(64)
        self.reset_cost()
        fresh = self.changes(limit=1)
        self.assertLessEqual(fresh["limit"], 64)
        self.assertTrue(small_calls >= 2)
        self.assertLessEqual(small_calls, 20)
        self.assertLessEqual(small_rows, 256)
        # Bounded selected-thread cost: fresh single-item page stays bounded.
        self.assertLessEqual(self.calls, 20)
        self.assertLessEqual(self.rows_seen, 256)

    def test_limit_bounds_threads_per_response(self):
        for item in (A, B, C):
            self.append_item(item)
        for limit in (1, 2):
            out = self.changes(limit=limit)
            self.assertLessEqual(len(out["items"]), limit)
        with self.assertRaises(ConversionError):
            self.changes(limit=0)
        with self.assertRaises(ConversionError):
            self.changes(limit=65)


if __name__ == "__main__":
    unittest.main()
