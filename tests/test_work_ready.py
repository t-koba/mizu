"""Parity and fail-closed tests for the pre-cutover ready-work projection."""
import sys
from pathlib import Path
from unittest.mock import patch

from support import Fixture
from mizu.errors import Denied
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore
from test_work_view import ITEM_A, QUEUES, SCHEMA, row

ROOT = Path(__file__).resolve().parents[1]
DEV = ROOT / "examples" / "development"
with patch("sys.path", [str(DEV), *sys.path]):
    import work_catalog
    import work_ready


class WorkReadyProjectionTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def item(self, key, *, actor="worker", status="open", wait=None):
        created = self.store.create(idempotency_key=key, title=key, actor=actor)["record"]["work_item"]
        if status != "open" or wait is not None:
            self.store.transition(created["id"], expected_rev=1, status=status,
                                  actor=actor, wait=wait)
        return self.store.get(created["id"])

    def entry(self, item, candidate, seed):
        view = {"item": item["id"], "title": item["title"],
                "status": item["status"], "rev": item["rev"],
                "holder": ("role:" + item["holder"] if item.get("holder") is not None else None)}
        if item.get("origin") is not None:
            view["origin"] = item["origin"]
        if item.get("wait") is not None:
            view["wait"] = item["wait"]
        return {"id": candidate * 32, "item": item["id"], "seed_event": seed * 32,
                "view": view}

    def catalog(self, *items):
        entries = [self.entry(item, "abcd"[index], "ef01"[index])
                   for index, item in enumerate(items)]
        return {"active": entries, "stale": [], "incomplete": [],
                "coverage_incomplete": False, "item_filter": None}

    def test_no_wait_candidates_match_store_membership_and_capacity(self):
        items = [
            self.item("open-one"),
            self.item("doing-worker", status="doing"),
            self.item("doing-searcher", actor="searcher", status="doing"),
            self.item("open-two"),
        ]
        self.store.doing_limit = 2
        catalog = self.catalog(*items)
        store_page = self.store.page_ready(limit=100, role_name="worker")
        queue_all = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=2, limit=100)
        self.assertEqual({row["id"] for row in queue_all["items"]},
                         {row["id"] for row in store_page["items"]})
        self.assertEqual(queue_all["total"], store_page["total"])
        self.assertEqual(queue_all["capacity_in_use"], store_page["capacity_in_use"])
        self.assertTrue(queue_all["coverage_complete"])
        self.assertEqual(queue_all["unsupported_count"], 0)
        self.assertEqual(queue_all["ordering_basis"], "status_item_id_v1")
        self.assertFalse(queue_all["runtime_parity"])

        first = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=2, limit=1)
        second = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=2, limit=1,
            cursor=first["next_cursor"])
        self.assertEqual([row["id"] for row in (first["items"] + second["items"])],
                         [row["id"] for row in queue_all["items"][:2]])
        self.assertEqual(first["overflow_count"], queue_all["total"] - 1)
        self.assertTrue(first["truncated"])
        self.assertEqual(first["next_cursor"],
                         f"wr1|{first['items'][0]['status']}|{first['items'][0]['id']}")
        reversed_catalog = {**catalog, "active": list(reversed(catalog["active"]))}
        reversed_page = work_ready.project_ready(
            reversed_catalog, role="role:worker", capacity_limit=2, limit=100)
        self.assertEqual([row["id"] for row in queue_all["items"]],
                         [row["id"] for row in reversed_page["items"]])

    def test_capacity_and_other_role_ownership_are_applied_before_selection(self):
        items = [self.item("open"), self.item("doing", status="doing"),
                 self.item("other-role", actor="searcher", status="doing")]
        catalog = self.catalog(*items)
        page = work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)
        self.assertEqual([row["id"] for row in page["items"]], [items[1]["id"]])
        self.assertEqual(page["capacity_in_use"], 1)
        self.assertEqual(page["total"], 1)

    def test_exhausted_real_catalog_projects_ready_candidates(self):
        queue_root = self.root / "queues"
        queue_root.mkdir()
        queues = QueueStore(queue_root, parse_queues(QUEUES))

        def query(args):
            return query_queue(queues, args["queue"], "role:worker",
                               query=args["query"], cursor=args.get("cursor"))

        def message(identifier):
            try:
                return queues.message(identifier, "role:worker")
            except Denied as exc:
                if exc.args == (f"No message {identifier}",):
                    return None
                raise

        raw = row("item", ITEM_A, 1, 1)
        source = {key: raw[key] for key in ("queue", "id", "refs", "body")}
        chunks, candidate, seed = work_catalog.activation_writes(
            query, source, SCHEMA, message_lookup=message)
        for request in (*chunks, candidate, seed):
            queues.append(request["queue"], request["body"], "role:worker",
                          id=request["id"], refs=request["refs"])
        transition = row("transition", ITEM_A, 2, 2, refs=[source["id"]],
                         status="doing", holder="role:worker")
        queues.append("work", transition["body"], "role:worker",
                      id=transition["id"], refs=transition["refs"])
        catalog = work_catalog.project_catalog(
            query, SCHEMA, message_lookup=message)
        self.assertIsNone(catalog["item_filter"])
        page = work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)
        self.assertEqual([entry["id"] for entry in page["items"]], [ITEM_A])
        self.assertTrue(page["coverage_complete"])

    def test_waiting_and_blocked_work_are_never_promoted(self):
        self.store.doing_limit = 3
        items = [
            self.item("open"),
            self.item("doing-wait", status="doing",
                      wait={"kind": "deadline", "at": "2999-01-01T00:00:00+00:00"}),
            self.item("blocked", status="blocked", wait={
                "kind": "deadline", "at": "2999-01-01T00:00:00+00:00"}),
            self.item("doing-unknown", status="doing"),
        ]
        catalog = self.catalog(*items)
        catalog["active"][3]["view"]["wait"] = {"kind": "unknown-extension"}
        page = work_ready.project_ready(catalog, role="role:worker", capacity_limit=3)
        self.assertEqual([row["id"] for row in page["items"]], [items[0]["id"]])
        self.assertEqual(page["capacity_in_use"], 2)
        self.assertEqual(page["unsupported_count"], 3)
        self.assertFalse(page["coverage_complete"])

    def test_incomplete_filtered_duplicate_and_malformed_catalogs_fail_closed(self):
        item = self.item("open")
        catalog = self.catalog(item)
        with self.assertRaisesRegex(work_ready.ConversionError, "global unfiltered"):
            work_ready.project_ready({**catalog, "item_filter": item["id"]},
                                     role="role:worker", capacity_limit=1)
        with self.assertRaisesRegex(work_ready.ConversionError, "complete catalog"):
            work_ready.project_ready({**catalog, "coverage_incomplete": True},
                                     role="role:worker", capacity_limit=1)
        with self.assertRaisesRegex(work_ready.ConversionError, "duplicate"):
            work_ready.project_ready({**catalog, "active": catalog["active"] * 2},
                                     role="role:worker", capacity_limit=1)
        malformed = {**catalog, "active": [dict(catalog["active"][0], view={
            **catalog["active"][0]["view"], "status": []})]}
        with self.assertRaisesRegex(work_ready.ConversionError, "invalid ready-work item view"):
            work_ready.project_ready(malformed, role="role:worker", capacity_limit=1)
        with self.assertRaisesRegex(work_ready.ConversionError, "cursor"):
            work_ready.project_ready(catalog, role="role:worker", capacity_limit=1,
                                     cursor="not-a-cursor")


if __name__ == "__main__":
    import unittest
    unittest.main()
