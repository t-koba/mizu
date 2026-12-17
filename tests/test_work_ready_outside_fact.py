"""Focused tests for the preparation-only exact outside_fact ready slice."""

import hashlib
import unittest

from mizu.kernel import parse_queues
from test_work_ready_object import QUEUES, ReadyQueueCase, VIEW_TIMESTAMP, WORKER, work_ready

DECLARATIONS = parse_queues(QUEUES)
WAITER = "wi_" + "f" * 32
OTHER = "wi_" + "0" * 32
OPEN_ID = "wi_" + "a" * 32


def outside_wait(queue, observation):
    return {"kind": "outside_fact", "queue": queue, "observation": observation}


def outside_digest(observation):
    return hashlib.sha256(observation.encode("utf-8")).hexdigest()


def blocked_view(item_id, wait, *, holder=WORKER):
    return {"item": item_id, "title": "Example", "status": "blocked",
            "rev": 2, "holder": holder, "wait": wait,
            "created_at": VIEW_TIMESTAMP}


def open_view(item_id):
    return {"item": item_id, "title": "Example", "status": "open",
            "rev": 2, "holder": WORKER, "created_at": VIEW_TIMESTAMP}


class OutsideFactCoreTests(ReadyQueueCase):
    def notice(self, observation, *, author="host", **kwargs):
        body = {"body": observation, "outside_fact_digest": outside_digest(observation)}
        return self.store.append("notices", body, author, **kwargs)

    def assert_scopes(self, *expected):
        self.assertEqual(self.reads, list(expected))
        self.reads.clear()

    def test_only_unsupported_needs_no_budget_or_query(self):
        unsupported = outside_wait("questions", "Release installed")
        entries = [blocked_view(WAITER, unsupported), open_view(OPEN_ID)]
        for budget in (None, 0):
            for query in (self.query, None):
                kwargs = {"queue_query": query,
                          "queue_declarations": DECLARATIONS}
                if budget is not None:
                    kwargs["outside_fact_budget"] = budget
                catalog = self.catalog(entries)
                self.reads.clear()
                result = work_ready.project_ready(
                    catalog, role=WORKER, capacity_limit=10, **kwargs)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["total"], 1)
                self.assertEqual([item["id"] for item in result["items"]], [OPEN_ID])
                self.assert_scopes()

    def test_unsupported_queue_does_not_consume_budget(self):
        self.notice("Release installed")
        unsupported = outside_wait("questions", "Release installed")
        valid = outside_wait("notices", "Release installed")
        self.reads.clear()
        # OTHER sorts before WAITER; input order is reversed to prove the
        # unsupported declaration reserves no budget unit for itself.
        views = [blocked_view(WAITER, valid),
                 blocked_view(OTHER, unsupported)]
        catalog = self.catalog(views)
        result = work_ready.project_ready(
            catalog, role=WORKER, capacity_limit=10,
            queue_query=self.query, queue_declarations=DECLARATIONS,
            outside_fact_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual([item["id"] for item in result["items"]], [WAITER])
        self.assertEqual(result["items"][0]["wait"], valid)
        self.assert_scopes(("notices", {"field": "body.outside_fact_digest",
                                        "value": outside_digest("Release installed")}))

    def test_supported_wait_requires_budget_query_and_declarations(self):
        wait = outside_wait("notices", "hello")
        catalog = self.catalog([blocked_view(WAITER, wait)])
        # Missing or zero budget rejects the call.
        with self.assertRaises(work_ready.ConversionError):
            work_ready.project_ready(
                catalog, role=WORKER, capacity_limit=10,
                queue_query=self.query, queue_declarations=DECLARATIONS)
        with self.assertRaises(work_ready.ConversionError):
            work_ready.project_ready(
                catalog, role=WORKER, capacity_limit=10,
                queue_query=self.query, queue_declarations=DECLARATIONS,
                outside_fact_budget=0)
        # Missing or non-callable query rejects the call.
        for bad_query in (None, "query"):
            with self.subTest(bad_query=bad_query):
                with self.assertRaises(work_ready.ConversionError):
                    work_ready.project_ready(
                        catalog, role=WORKER, capacity_limit=10,
                        queue_query=bad_query,
                        queue_declarations=DECLARATIONS,
                        outside_fact_budget=1)
        # Missing or non-mapping declarations reject the call.
        for bad_declarations in (None, "declarations"):
            # A missing mapping remains invalid for a syntactically valid wait.
            with self.subTest(bad_declarations=bad_declarations):
                with self.assertRaises(work_ready.ConversionError):
                    work_ready.project_ready(
                        catalog, role=WORKER, capacity_limit=10,
                        queue_query=self.query,
                        queue_declarations=bad_declarations,
                        outside_fact_budget=1)


if __name__ == "__main__":
    unittest.main()
