"""Queue-backed regression tests for the bounded object_resolved ready slice."""
import hashlib
import importlib
import json
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

from mizu.fs import canonical
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore
from mizu_development import open_pages
from support import DevelopmentWorkFixture, select_work_config

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
DEV = ROOT / "examples" / "development"
QUEUES = tomllib.loads((DEV / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
WORKER = "role:worker"
SEARCHER = "role:searcher"


def _load(name):
    if (SRC / "mizu_development" / (name + ".py")).is_file():
        return importlib.import_module("mizu_development." + name)
    with patch("sys.path", [str(DEV), *sys.path]):
        return __import__(name)


work_ready = _load("work_ready")
work_lineage = _load("work_lineage")
work_view = _load("work_view")
VERIFIED_SNAPSHOT = "verified_snapshot_v1"
UNBOUND_DELIVERY = {"delivery_schema": 1, "delivery": "null\n"}

VIEW_TIMESTAMP = "2026-01-01T00:00:00+00:00"
WAITER = "wi_" + "0" * 32
TARGET_A = "wi_" + "a" * 32
TARGET_B = "wi_" + "b" * 32
TARGET_C = "wi_" + "c" * 32


def object_wait(item, **metadata):
    return {"kind": "object_resolved", "subject": {"type": "work_item", "id": item},
            **metadata}


class ReadyQueueCase(unittest.TestCase):
    def setUp(self):
        select_work_config(self)
        self.tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(self.tmp)
        self.store = QueueStore(self.root / "queues", parse_queues(QUEUES))
        self.appended = []
        self.lineage_appended = []
        self.reads = []

    def query(self, request, *, actor=WORKER):
        scope = request.get("query", {}).get("scope")
        self.reads.append((request.get("queue"), dict(scope) if isinstance(scope, dict) else scope))
        return query_queue(self.store, request["queue"], actor,
                           query=request["query"], cursor=request.get("cursor"))

    def snapshot_lookup(self, key):
        return None

    def message_lookup(self, key):
        return None

    def append(self, item, kind, rev, status, refs=(), **fields):
        projection = UNBOUND_DELIVERY if kind == "transition" else {}
        row = self.store.append("work", {"item": item, "title": "Example", "kind": kind,
                                         "rev": rev, "status": status, **projection, **fields},
                                WORKER, refs=list(refs))
        self.appended.append(row)
        return row["id"]

    def waiting(self, item, wait, *, status="blocked", holder=WORKER):
        seed = self.append(item, "item", 1, "open")
        transition = self.append(item, "transition", 2, status, [seed], holder=holder)
        self.append(item, "wait", 2, status, [transition], body=json.dumps(wait))
        return seed

    def close(self, item, status, **completion):
        seed = self.append(item, "item", 1, "open")
        transition = self.append(item, "transition", 2, status, [seed], reason="Closed")
        # A live worker drop is its own terminal event; a separate completion
        # would be a duplicate. Other terminal states keep their separate proof.
        if status == "dropped":
            return transition
        return self.append(item, "completion", 2, status, [transition], reason="Closed", **completion)

    def continued(self, item, target):
        seed = self.append(item, "item", 1, "open")
        source_event = self.append(item, "transition", 2, "continued", [seed], reason="Continued")
        self.append(item, "completion", 2, "continued", [source_event], reason="Continued")
        target_event = self.append(target, "item", 1, "open")
        body = {"kind": "continuation", "source_item": item,
                "source_event": source_event, "source_rev": 2,
                "target_item": target, "target_event": target_event,
                "target_rev": 1}
        row = self.store.append("work_lineage", body, WORKER,
                                refs=[source_event, target_event],
                                id=work_lineage.edge_id(item, source_event, target))
        self.lineage_appended.append(row)
        return source_event, target_event

    def recorded_done_target(self, item):
        bundle = canonical({"completion_rule": None, "completion_policy": VERIFIED_SNAPSHOT,
                            "delivery_schema": 1, "delivery": None})
        return self.close(item, "done", proof=hashlib.sha256(bundle).hexdigest(),
                          proof_bundle=bundle.decode())

    def catalog_entry(self, item_id, view, *, candidate=None, seed=None, index=0):
        return {"id": candidate or f"{1000 + index:032x}",
                "item": item_id,
                "seed_event": seed or f"{2000 + index:032x}",
                "view": view}

    def view_for_catalog(self, item_id):
        thread = work_view.project_thread(self.query, item_id, SCHEMA,
                                          snapshot_lookup=self.snapshot_lookup,
                                          message_lookup=self.message_lookup)
        self.reads.clear()
        assert thread is not None, f"thread absent for {item_id}"
        item = thread["item"]
        view = {"item": item["item"], "title": item["title"], "status": item["status"],
                "rev": item["rev"], "holder": item.get("holder"),
                "created_at": item["created_at"]}
        if item.get("origin") is not None:
            view["origin"] = item["origin"]
        if item.get("wait") is not None:
            view["wait"] = item["wait"]
        if item.get("wait_resolution") is not None:
            view["wait_resolution"] = item["wait_resolution"]
        return view

    def catalog(self, views):
        entries = [self.catalog_entry(view["item"], view, index=index)
                   for index, view in enumerate(views)]
        return {"active": entries, "stale": [], "incomplete": [],
                "coverage_incomplete": False, "item_filter": None}

    def ready(self, catalog, **kwargs):
        kwargs.setdefault("role", WORKER)
        kwargs.setdefault("capacity_limit", 10)
        kwargs.setdefault("queue_query", self.query)
        kwargs.setdefault("schema", SCHEMA)
        kwargs.setdefault("snapshot_lookup", self.snapshot_lookup)
        kwargs.setdefault("message_lookup", self.message_lookup)
        if "replay_budget" not in kwargs:
            kwargs["replay_budget"] = 8
        if "object_wait_chain_limit" not in kwargs:
            kwargs["object_wait_chain_limit"] = 8
        return work_ready.project_ready(catalog, **kwargs)

    def delivery_snapshot(self):
        principals = (WORKER, SEARCHER, "operator", "host")
        return {(queue, row["seq"], principal): self.store.delivered(queue, row["seq"], principal)
                for queue, rows in (("work", self.appended), ("work_lineage", self.lineage_appended))
                for row in rows for principal in principals}

    def snapshot_tree(self):
        return sorted((str(path.relative_to(self.root)),
                       hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None)
                      for path in self.root.rglob("*"))

    def threads(self, *items):
        out = {}
        for item in items:
            thread = work_view.project_thread(self.query, item, SCHEMA,
                                              snapshot_lookup=self.snapshot_lookup,
                                              message_lookup=self.message_lookup)
            out[item] = None if thread is None else thread["item"]
        self.reads.clear()
        return out


class DuePendingAbsentTests(ReadyQueueCase):
    def test_complete_candidate_slice_does_not_claim_source_coverage(self):
        page = self.ready(self.catalog([]))

        self.assertTrue(page["coverage_complete"])
        self.assertFalse(page["source_coverage_proved"])
        self.assertEqual(page["items"], [])

    def test_self_target_is_unsupported_without_budget_or_queue_query(self):
        self.waiting(WAITER, object_wait(WAITER))
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()

        page = work_ready.project_ready(catalog, role=WORKER, capacity_limit=10)

        self.assertEqual(page["items"], [])
        self.assertEqual(page["wait_outcomes"], {
            "scope": "role_visible_supplied_catalog_waiters",
            "due": 0, "pending": 0, "unsupported": 1,
        })
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)
        self.assertEqual(self.reads, [])

    def test_due_dropped_target_preserves_blocked_status(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        before_threads = self.threads(WAITER, TARGET_A)
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        before_tree = self.snapshot_tree()
        before_delivery = self.delivery_snapshot()
        page = self.ready(catalog)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER])
        self.assertEqual(page["items"][0]["status"], "blocked")
        self.assertEqual(page["items"][0]["holder"], WORKER)
        self.assertEqual(page["items"][0]["wait"], object_wait(TARGET_A))
        self.assertEqual(page["total"], 1)
        self.assertTrue(page["coverage_complete"])
        self.assertFalse(page["source_coverage_proved"])
        self.assertEqual(page["unsupported_count"], 0)
        self.assertFalse(page["runtime_parity"])
        self.assertEqual(self.threads(WAITER, TARGET_A), before_threads)
        self.assertEqual(self.snapshot_tree(), before_tree)
        self.assertEqual(self.delivery_snapshot(), before_delivery)

    def test_due_wait_with_smoke_refs_is_preserved_without_side_effects(self):
        wait = object_wait(TARGET_A, smoke_refs=[])
        self.waiting(WAITER, wait)
        self.close(TARGET_A, "dropped")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        before_tree = self.snapshot_tree()
        before_delivery = self.delivery_snapshot()

        page = self.ready(catalog)

        self.assertEqual([row["id"] for row in page["items"]], [WAITER])
        self.assertEqual(page["items"][0]["wait"], wait)
        self.assertEqual(page["items"][0]["status"], "blocked")
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(self.snapshot_tree(), before_tree)
        self.assertEqual(self.delivery_snapshot(), before_delivery)

    def test_malformed_wait_metadata_is_unsupported(self):
        for wait in (object_wait(TARGET_A, smoke_refs=["bad"]),
                     {**object_wait(TARGET_A), "unexpected": True}):
            with self.subTest(wait=wait):
                view = {"item": WAITER, "title": "Example", "status": "blocked",
                        "rev": 2, "holder": WORKER, "wait": wait,
                        "created_at": VIEW_TIMESTAMP}
                page = work_ready.project_ready(
                    self.catalog([view]), role=WORKER, capacity_limit=10)
                self.assertEqual(page["items"], [])
                self.assertFalse(page["coverage_complete"])
                self.assertEqual(page["unsupported_count"], 1)

    def test_continued_target_is_pending_after_exact_lineage_replay(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        source_event, _ = self.continued(TARGET_A, TARGET_B)
        before_threads = self.threads(WAITER, TARGET_A, TARGET_B)
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        before_tree = self.snapshot_tree()
        before_delivery = self.delivery_snapshot()
        self.reads.clear()

        page = self.ready(catalog)

        self.assertEqual(page["items"], [])
        self.assertEqual(page["total"], 0)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)
        self.assertEqual(page["wait_outcomes"]["pending"], 1)
        self.assertFalse(page["runtime_parity"])
        self.assertEqual(self.reads, [
            ("work", {"field": "body.item", "value": WAITER}),
            ("work", {"field": "body.item", "value": TARGET_A}),
            ("work_lineage", {"field": "body.source_event", "value": source_event}),
            ("work", {"field": "body.item", "value": TARGET_B}),
        ])
        self.assertEqual(self.threads(WAITER, TARGET_A, TARGET_B), before_threads)
        self.assertEqual(self.snapshot_tree(), before_tree)
        self.assertEqual(self.delivery_snapshot(), before_delivery)

    def test_recorded_done_target_with_digest_bound_bundle_is_ready(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.recorded_done_target(TARGET_A)
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        page = self.ready(catalog)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER])
        self.assertEqual(page["items"][0]["status"], "blocked")
        self.assertTrue(page["coverage_complete"])

    def test_pending_open_target_is_excluded_with_complete_coverage(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.append(TARGET_A, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        page = self.ready(catalog)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["total"], 0)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)
        self.assertEqual(page["wait_outcomes"]["pending"], 1)

    def test_declared_status_vocabulary_is_read_once_for_object_waiters(self):
        second_waiter = "wi_" + "1" * 32
        self.waiting(WAITER, object_wait(TARGET_A))
        self.append(TARGET_A, "item", 1, "open")
        self.waiting(second_waiter, object_wait(TARGET_B))
        self.append(TARGET_B, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER),
                                self.view_for_catalog(second_waiter)])

        with patch.object(work_ready.work_view, "status_choices",
                          wraps=work_ready.work_view.status_choices) as status_choices:
            page = self.ready(catalog)

        status_choices.assert_called_once_with()
        self.assertEqual(page["wait_outcomes"]["pending"], 2)
        self.assertEqual(page["wait_outcomes"]["unsupported"], 0)
        self.assertTrue(page["coverage_complete"])

    def test_unavailable_declared_statuses_leave_object_wait_unsupported(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.append(TARGET_A, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER)])

        with patch.object(work_ready.work_view, "status_choices",
                          side_effect=ValueError("unavailable status policy")):
            page = self.ready(catalog)

        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["wait_outcomes"]["unsupported"], 1)

    def test_pending_blocked_target_is_excluded(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B))
        self.append(TARGET_B, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        page = self.ready(catalog)
        self.assertEqual(page["items"], [])
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)

    def test_absent_target_is_unsupported_incomplete(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        page = self.ready(catalog)
        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)

    def test_unavailable_target_query_is_unsupported_incomplete(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.append(TARGET_A, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER)])

        def failing(request):
            scope = request.get("query", {}).get("scope", {})
            if scope.get("value") == TARGET_A:
                raise Exception("boom")
            return self.query(request)

        page = work_ready.project_ready(
            catalog, role=WORKER, capacity_limit=10, queue_query=failing,
            schema=SCHEMA, snapshot_lookup=self.snapshot_lookup,
            message_lookup=self.message_lookup, replay_budget=8,
            object_wait_chain_limit=8)
        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)

    def test_malformed_target_thread_is_unsupported_incomplete(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        # Target blocked without its same-revision wait: replay fails closed.
        seed = self.append(TARGET_A, "item", 1, "open")
        self.append(TARGET_A, "transition", 2, "blocked", [seed], holder=WORKER)
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        page = self.ready(catalog)
        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)

    def test_stale_catalog_wait_mismatch_is_unsupported(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        self.close(TARGET_B, "dropped")
        view = self.view_for_catalog(WAITER)
        view["wait"] = object_wait(TARGET_B)  # Catalog disagrees with replayed waiter.
        catalog = self.catalog([view])
        page = self.ready(catalog)
        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)

    def test_stale_catalog_revision_mismatch_is_unsupported(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        view = self.view_for_catalog(WAITER)
        view["rev"] += 1
        page = self.ready(self.catalog([view]))
        self.assertEqual(page["items"], [])
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)

    def test_non_object_waits_stay_unsupported_without_budget(self):
        calls = []
        for wait in ({"kind": "code_change", "digest": "b" * 64},
                     {"kind": "outside_fact", "queue": "notices",
                      "observation": "Release installed"}):
            with self.subTest(wait=wait):
                view = {"item": WAITER, "title": "Example", "status": "blocked",
                        "rev": 2, "holder": WORKER, "wait": wait,
                        "created_at": VIEW_TIMESTAMP}
                page = work_ready.project_ready(
                    self.catalog([view]), role=WORKER, capacity_limit=10,
                    queue_query=lambda *args, **kwargs: calls.append(args))
                self.assertEqual(page["items"], [])
                self.assertFalse(page["coverage_complete"])
                self.assertEqual(page["unsupported_count"], 1)
        self.assertEqual(calls, [])


class BudgetVisibilityPropagationTests(ReadyQueueCase):
    def test_positive_budget_required_when_relevant_waits_present(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        for bad in (None, 0, -1, True, "8", 1.0):
            kwargs = {"role": WORKER, "capacity_limit": 10, "queue_query": self.query,
                      "schema": SCHEMA, "object_wait_chain_limit": 8}
            if bad is not None:
                kwargs["replay_budget"] = bad
            with self.subTest(budget=bad):
                with self.assertRaises(work_ready.ConversionError):
                    work_ready.project_ready(catalog, **kwargs)
        for bad in (None, 0, -1, True, "8", 1.0):
            kwargs = {"role": WORKER, "capacity_limit": 10, "queue_query": self.query,
                      "schema": SCHEMA, "replay_budget": 8}
            if bad is not None:
                kwargs["object_wait_chain_limit"] = bad
            with self.subTest(chain_limit=bad):
                with self.assertRaises(work_ready.ConversionError):
                    work_ready.project_ready(catalog, **kwargs)
        # Missing queue query or schema also fails closed when relevant waits exist.
        with self.assertRaises(work_ready.ConversionError):
            work_ready.project_ready(catalog, role=WORKER, capacity_limit=10,
                                     schema=SCHEMA, replay_budget=8,
                                     object_wait_chain_limit=8)
        with self.assertRaises(work_ready.ConversionError):
            work_ready.project_ready(catalog, role=WORKER, capacity_limit=10,
                                     queue_query=self.query, replay_budget=8,
                                     object_wait_chain_limit=8)

    def test_budget_exhaustion_keeps_known_results(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_B, object_wait(TARGET_C))
        self.close(TARGET_A, "dropped")
        self.close(TARGET_C, "dropped")
        catalog = self.catalog([self.view_for_catalog(WAITER), self.view_for_catalog(TARGET_B)])
        full = self.ready(catalog, replay_budget=8)
        self.assertEqual({row["id"] for row in full["items"]}, {WAITER, TARGET_B})
        self.assertTrue(full["coverage_complete"])
        limited = self.ready(catalog, replay_budget=1)
        self.assertEqual(len(limited["items"]), 1)
        self.assertEqual(limited["unsupported_count"], 1)
        self.assertFalse(limited["coverage_complete"])
        self.assertEqual(limited["total"], 1)
        self.assertEqual(limited["overflow_count"], 0)
        self.assertFalse(limited["truncated"])
        self.assertIsNone(limited["next_cursor"])

    def test_replay_budget_uses_readiness_order_not_catalog_order(self):
        other = "wi_" + "1" * 32
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        self.waiting(other, object_wait(TARGET_B))
        self.close(TARGET_B, "dropped")
        views = [self.view_for_catalog(WAITER), self.view_for_catalog(other)]
        entries = self.catalog(views)["active"]
        expected = min((work_ready._row(entry)[2], entry["item"]) for entry in entries)[1]

        for ordered in (entries, list(reversed(entries))):
            with self.subTest(order=[entry["item"] for entry in ordered]):
                catalog = {**self.catalog([]), "active": ordered}
                page = self.ready(catalog, replay_budget=1)
                self.assertEqual([row["id"] for row in page["items"]], [expected])
                self.assertEqual(page["unsupported_count"], 1)
                self.assertFalse(page["coverage_complete"])

    def test_role_invisible_waiter_makes_no_query(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        view = self.view_for_catalog(WAITER)
        self.assertEqual(view["holder"], WORKER)
        catalog = self.catalog([view])
        self.reads.clear()
        # Blocked waiter held by worker is invisible to searcher: no replay, no budget.
        page = work_ready.project_ready(catalog, role=SEARCHER, capacity_limit=10)
        self.assertEqual(page["items"], [])
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)
        self.assertEqual(self.reads, [])

    def test_exact_lookup_callbacks_propagate(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        seen_scopes = []

        def strict_query(request):
            self.assertEqual(request.get("queue"), "work")
            scope = request.get("query", {}).get("scope")
            self.assertEqual(set(scope), {"field", "value"})
            self.assertEqual(scope["field"], "body.item")
            self.assertTrue(scope["value"] in (WAITER, TARGET_A))
            seen_scopes.append(scope["value"])
            return self.query(request)

        snapshot, message = self.snapshot_lookup, self.message_lookup
        captured = {}
        original = work_view.project_thread

        def spy(queue_query, item, schema, *, snapshot_lookup=None, message_lookup=None):
            captured.setdefault(item, []).append((snapshot_lookup, message_lookup))
            return original(queue_query, item, schema,
                            snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)

        with patch.object(work_view, "project_thread", side_effect=spy):
            page = work_ready.project_ready(
                catalog, role=WORKER, capacity_limit=10, queue_query=strict_query,
                schema=SCHEMA, snapshot_lookup=snapshot, message_lookup=message,
                replay_budget=8, object_wait_chain_limit=8)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER])
        self.assertEqual(sorted(seen_scopes), sorted([WAITER, TARGET_A]))
        # Both waiter and target replays received the injected lookups verbatim.
        self.assertEqual(set(captured), {WAITER, TARGET_A})
        for item, calls in captured.items():
            for snapshot_passed, message_passed in calls:
                self.assertIs(snapshot_passed, snapshot)
                self.assertIs(message_passed, message)

    def test_held_doing_due_is_ready_and_open_respects_capacity(self):
        self.waiting(WAITER, object_wait(TARGET_A), status="doing")
        self.close(TARGET_A, "dropped")
        self.append(TARGET_B, "item", 1, "open")
        waiter_view = self.view_for_catalog(WAITER)
        open_view = self.view_for_catalog(TARGET_B)
        catalog = self.catalog([waiter_view, open_view])
        # Doing slot is occupied by the waiter itself; open still fits with limit 10.
        page = self.ready(catalog, replay_budget=8)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER, TARGET_B])
        self.assertEqual(page["items"][0]["status"], "doing")
        self.assertEqual(page["capacity_in_use"], 1)
        # At capacity with an unrelated held doing item, open stays gated but due doing stays.
        self.waiting(TARGET_C, object_wait(TARGET_B), status="doing")
        doing_view = self.view_for_catalog(TARGET_C)
        gated = self.catalog([waiter_view, open_view, doing_view])
        gated_page = work_ready.project_ready(
            gated, role=WORKER, capacity_limit=1, queue_query=self.query, schema=SCHEMA,
            snapshot_lookup=self.snapshot_lookup, message_lookup=self.message_lookup,
            replay_budget=8, object_wait_chain_limit=8)
        self.assertEqual([row["id"] for row in gated_page["items"]], [WAITER])
        self.assertEqual(gated_page["capacity_in_use"], 2)

    def test_ordering_cursors_and_parity_with_due_rows(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        self.append(TARGET_B, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER), self.view_for_catalog(TARGET_B)])
        page = self.ready(catalog, replay_budget=8)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER, TARGET_B])
        self.assertFalse(page["runtime_parity"])
        first = self.ready(catalog, replay_budget=8, limit=1)
        self.assertTrue(first["truncated"])
        self.assertIsNotNone(first["next_cursor"])
        second = work_ready.project_ready(
            catalog, role=WORKER, capacity_limit=10, queue_query=self.query, schema=SCHEMA,
            snapshot_lookup=self.snapshot_lookup, message_lookup=self.message_lookup,
            replay_budget=8, object_wait_chain_limit=8, limit=1, cursor=first["next_cursor"])
        self.assertEqual([row["id"] for row in second["items"]], [TARGET_B])
        self.assertFalse(second["runtime_parity"])


class BlockedChainTests(ReadyQueueCase):

    def test_two_item_cycle_is_unsupported(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B))
        self.waiting(TARGET_B, object_wait(TARGET_A))
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        page = self.ready(catalog, object_wait_chain_limit=8)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["wait_outcomes"]["pending"], 0)
        self.assertEqual(page["wait_outcomes"]["unsupported"], 1)
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(self.reads, [
            ("work", {"field": "body.item", "value": WAITER}),
            ("work", {"field": "body.item", "value": TARGET_A}),
            ("work", {"field": "body.item", "value": TARGET_B}),
        ])

    def test_longer_cycle_back_to_waiter_is_unsupported(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B), status="doing")
        self.waiting(TARGET_B, object_wait(TARGET_C))
        self.waiting(TARGET_C, object_wait(WAITER))
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        page = self.ready(catalog, object_wait_chain_limit=8)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["wait_outcomes"]["unsupported"], 1)
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(self.reads, [
            ("work", {"field": "body.item", "value": WAITER}),
            ("work", {"field": "body.item", "value": TARGET_A}),
            ("work", {"field": "body.item", "value": TARGET_B}),
            ("work", {"field": "body.item", "value": TARGET_C}),
        ])

    def test_active_chain_ending_open_is_pending(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B))
        self.append(TARGET_B, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        page = self.ready(catalog, object_wait_chain_limit=8)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["wait_outcomes"]["pending"], 1)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(self.reads, [
            ("work", {"field": "body.item", "value": WAITER}),
            ("work", {"field": "body.item", "value": TARGET_A}),
            ("work", {"field": "body.item", "value": TARGET_B}),
        ])

    def test_direct_terminal_target_is_due(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.close(TARGET_A, "dropped")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        page = self.ready(catalog, object_wait_chain_limit=8)
        self.assertEqual([row["id"] for row in page["items"]], [WAITER])
        self.assertEqual(page["wait_outcomes"]["due"], 1)
        self.assertEqual(page["wait_outcomes"]["pending"], 0)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(self.reads, [
            ("work", {"field": "body.item", "value": WAITER}),
            ("work", {"field": "body.item", "value": TARGET_A}),
        ])

    def test_indirect_terminal_chain_is_pending(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B), status="doing")
        self.close(TARGET_B, "dropped")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        page = self.ready(catalog, object_wait_chain_limit=8)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["wait_outcomes"]["due"], 0)
        self.assertEqual(page["wait_outcomes"]["pending"], 1)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(self.reads, [
            ("work", {"field": "body.item", "value": WAITER}),
            ("work", {"field": "body.item", "value": TARGET_A}),
            ("work", {"field": "body.item", "value": TARGET_B}),
        ])

    def test_exact_chain_limit_bounds_targets_including_first(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B), status="doing")
        self.append(TARGET_B, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        exact = self.ready(catalog, object_wait_chain_limit=2)
        self.assertEqual(exact["wait_outcomes"]["pending"], 1)
        self.assertTrue(exact["coverage_complete"])
        self.assertEqual(len(self.reads), 3)
        self.reads.clear()
        short = self.ready(catalog, object_wait_chain_limit=1)
        self.assertEqual(short["items"], [])
        self.assertEqual(short["wait_outcomes"]["unsupported"], 1)
        self.assertFalse(short["coverage_complete"])
        self.assertEqual(self.reads, [
            ("work", {"field": "body.item", "value": WAITER}),
            ("work", {"field": "body.item", "value": TARGET_A}),
        ])

    def test_chain_needing_beyond_limit_reports_unsupported(self):
        other = "wi_" + "d" * 32
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B))
        self.waiting(TARGET_B, object_wait(other))
        self.append(other, "item", 1, "open")
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        short = self.ready(catalog, object_wait_chain_limit=2)
        self.assertEqual(short["wait_outcomes"]["unsupported"], 1)
        self.assertFalse(short["coverage_complete"])
        self.assertEqual(len(self.reads), 3)
        self.reads.clear()
        exact = self.ready(catalog, object_wait_chain_limit=3)
        self.assertEqual(exact["wait_outcomes"]["pending"], 1)
        self.assertTrue(exact["coverage_complete"])
        self.assertEqual(len(self.reads), 4)

    def test_chain_ending_at_non_work_item_wait_is_pending(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        inert_wait = {"kind": "object_resolved",
                      "subject": {"type": "queue", "id": WAITER}}
        self.waiting(TARGET_A, inert_wait)
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        page = self.ready(catalog, object_wait_chain_limit=8)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["wait_outcomes"]["pending"], 1)
        self.assertTrue(page["coverage_complete"])

    def test_missing_mid_chain_is_unsupported(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B))
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        page = self.ready(catalog, object_wait_chain_limit=8)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["wait_outcomes"]["unsupported"], 1)
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(self.reads, [
            ("work", {"field": "body.item", "value": WAITER}),
            ("work", {"field": "body.item", "value": TARGET_A}),
            ("work", {"field": "body.item", "value": TARGET_B}),
        ])

    def test_malformed_mid_chain_is_unsupported(self):
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, {**object_wait(TARGET_B), "unexpected": True})
        catalog = self.catalog([self.view_for_catalog(WAITER)])
        self.reads.clear()
        page = self.ready(catalog, object_wait_chain_limit=8)
        self.assertEqual(page["items"], [])
        self.assertEqual(page["wait_outcomes"]["unsupported"], 1)
        self.assertFalse(page["coverage_complete"])

    def test_each_chain_costs_one_replay_unit(self):
        other = "wi_" + "1" * 32
        self.waiting(WAITER, object_wait(TARGET_A))
        self.waiting(TARGET_A, object_wait(TARGET_B))
        self.close(TARGET_B, "dropped")
        self.waiting(other, object_wait(TARGET_C))
        self.close(TARGET_C, "dropped")
        catalog = self.catalog([self.view_for_catalog(WAITER), self.view_for_catalog(other)])
        full = self.ready(catalog, replay_budget=2, object_wait_chain_limit=8)
        self.assertEqual([row["id"] for row in full["items"]], [other])
        self.assertEqual(full["wait_outcomes"]["due"], 1)
        self.assertEqual(full["wait_outcomes"]["pending"], 1)
        self.assertTrue(full["coverage_complete"])
        limited = self.ready(catalog, replay_budget=1, object_wait_chain_limit=8)
        self.assertEqual(limited["unsupported_count"], 1)
        self.assertFalse(limited["coverage_complete"])


class KernelStoreParityTests(ReadyQueueCase):
    def setUp(self):
        super().setUp()
        self.kernel_fixture = DevelopmentWorkFixture("runTest")
        self.kernel_fixture.setUp()
        self.addCleanup(self.kernel_fixture.doCleanups)
        self.addCleanup(self.kernel_fixture.tearDown)
        self.kernel_store = self.kernel_fixture.project.work_items

    def assert_pages(self, stored, projected, expected, *, due, pending, wait=None):
        for page in (stored, projected):
            rows = [(row["id"], row["status"]) for row in page["items"]]
            self.assertEqual(rows, expected)
        self.assertEqual(stored["total"], projected["total"])
        if wait is not None:
            self.assertEqual(stored["items"][0]["wait"], wait)
            self.assertEqual(projected["items"][0]["wait"], wait)
        self.assertTrue(projected["coverage_complete"])
        self.assertFalse(projected["source_coverage_proved"])
        self.assertFalse(projected["runtime_parity"])
        self.assertEqual(projected["wait_outcomes"], {
            "scope": "role_visible_supplied_catalog_waiters",
            "due": due, "pending": pending, "unsupported": 0,
        })

    def compare_target(self, terminal):
        store = self.kernel_store
        target = store.create(idempotency_key=f"target-{terminal}", title="Target",
                              actor="worker")["record"]["work_item"]
        if terminal:
            store.transition(target["id"], expected_rev=1, status="dropped",
                             actor="worker", reason="Closed")
        waiter = store.create(idempotency_key=f"waiter-{terminal}", title="Waiter",
                              actor="worker")["record"]["work_item"]
        wait = object_wait(target["id"])
        store.transition(waiter["id"], expected_rev=1, status="blocked",
                         actor="worker", wait=wait)

        self.waiting(waiter["id"], wait)
        if terminal:
            self.close(target["id"], "dropped")
        else:
            self.append(target["id"], "item", 1, "open")
        views = [self.view_for_catalog(waiter["id"])]
        if not terminal:
            views.append(self.view_for_catalog(target["id"]))
        catalog = self.catalog(views)

        stored = open_pages.page_ready(store, limit=10, role_name="worker")
        projected = self.ready(catalog)
        expected = ([(waiter["id"], "blocked")] if terminal else
                    [(target["id"], "open")])
        self.assert_pages(stored, projected, expected, due=int(terminal),
                          pending=int(not terminal), wait=wait if terminal else None)

    def test_active_target_keeps_waiter_pending(self):
        self.compare_target(terminal=False)

    def test_dropped_target_makes_waiter_due(self):
        self.compare_target(terminal=True)

    def compare_chain(self, terminal):
        store = self.kernel_store
        final = store.create(idempotency_key=f"final-{terminal}", title="Final",
                             actor="worker")["record"]["work_item"]
        if terminal:
            store.transition(final["id"], expected_rev=1, status="dropped",
                             actor="worker", reason="Closed")
        middle = store.create(idempotency_key=f"middle-{terminal}", title="Middle",
                              actor="worker")["record"]["work_item"]
        middle_wait = object_wait(final["id"])
        store.transition(middle["id"], expected_rev=1, status="blocked",
                         actor="worker", wait=middle_wait)
        waiter = store.create(idempotency_key=f"outer-{terminal}", title="Outer",
                              actor="worker")["record"]["work_item"]
        outer_wait = object_wait(middle["id"])
        store.transition(waiter["id"], expected_rev=1, status="blocked",
                         actor="worker", wait=outer_wait)

        if terminal:
            self.close(final["id"], "dropped")
        else:
            self.append(final["id"], "item", 1, "open")
        self.waiting(middle["id"], middle_wait)
        self.waiting(waiter["id"], outer_wait)
        views = [self.view_for_catalog(waiter["id"]),
                 self.view_for_catalog(middle["id"])]
        if not terminal:
            views.append(self.view_for_catalog(final["id"]))
        catalog = self.catalog(views)

        stored = open_pages.page_ready(store, limit=10, role_name="worker")
        projected = self.ready(catalog)
        expected = ([(middle["id"], "blocked")] if terminal else
                    [(final["id"], "open")])
        self.assert_pages(stored, projected, expected, due=int(terminal),
                          pending=2 - int(terminal),
                          wait=middle_wait if terminal else None)

    def test_open_final_target_keeps_chain_waiters_pending(self):
        self.compare_chain(terminal=False)

    def test_dropped_final_target_resolves_only_middle_waiter(self):
        self.compare_chain(terminal=True)

    def test_due_object_doing_ready_with_sufficient_capacity_and_userland_gating(self):
        store = self.kernel_store
        target = store.create(idempotency_key="capacity-target", title="Target",
                              actor="worker")["record"]["work_item"]
        store.transition(target["id"], expected_rev=1, status="dropped",
                         actor="worker", reason="Closed")
        waiter = store.create(idempotency_key="capacity-object-waiter", title="Waiter",
                              actor="worker")["record"]["work_item"]
        store.transition(waiter["id"], expected_rev=1, status="doing", actor="worker")
        object_wait_record = object_wait(target["id"])
        store.transition(waiter["id"], expected_rev=2, status="doing", actor="worker",
                         wait=object_wait_record)
        future = store.create(idempotency_key="capacity-future-waiter", title="Future",
                              actor="worker")["record"]["work_item"]
        store.transition(future["id"], expected_rev=1, status="doing", actor="worker")
        store.transition(future["id"], expected_rev=2, status="doing", actor="worker",
                         wait={"kind": "code_change"})
        opening = store.create(idempotency_key="capacity-open", title="Open",
                               actor="worker")["record"]["work_item"]

        self.close(target["id"], "dropped")
        self.waiting(waiter["id"], object_wait_record, status="doing")
        self.append(opening["id"], "item", 1, "open")
        self.waiting(future["id"], object_wait(opening["id"]), status="doing")
        catalog = self.catalog([self.view_for_catalog(waiter["id"]),
                                self.view_for_catalog(future["id"]),
                                self.view_for_catalog(opening["id"])])

        stored = open_pages.page_ready(store, limit=10, role_name="worker")
        projected = self.ready(catalog, capacity_limit=10)
        self.assert_pages(stored, projected,
                          [(waiter["id"], "doing"), (opening["id"], "open")],
                          due=1, pending=1, wait=object_wait_record)
        self.assertEqual(projected["capacity_wait_outcomes"], {
            "scope": "role_held_doing_waiters_in_supplied_active_catalog",
            "pending": 1, "unsupported": 0,
        })
        self.assertEqual(projected["capacity_in_use"], 2)
        gated = self.ready(catalog, capacity_limit=1)
        self.assertEqual([row["id"] for row in gated["items"]], [waiter["id"]])
        self.assertEqual(gated["capacity_in_use"], 2)


if __name__ == "__main__":
    unittest.main()
