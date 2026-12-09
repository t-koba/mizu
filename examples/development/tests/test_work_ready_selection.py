"""Direct selection contract for work_ready.project_ready: visibility, capacity, order/page."""
import hashlib
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import ConversionError
    from work_ready import project_ready

WORKER = "role:worker"
OTHER = "role:other"

OPEN_MINE = "wi_" + "a" * 32
OPEN_UNOWNED = "wi_" + "b" * 32
OPEN_OTHER = "wi_" + "c" * 32
DOING_MINE = "wi_" + "d" * 32
DOING_OTHER = "wi_" + "e" * 32


def entry_for(item, *, status="open", holder=None, created_at=None,
              seed="s", ident="i", title="Example"):
    view = {"item": item, "status": status, "rev": 2, "title": title,
            "holder": holder}
    if created_at is not None:
        view["created_at"] = created_at
    seed_event = hashlib.sha256((seed + item).encode()).hexdigest()[:32]
    ident_value = hashlib.sha256((ident + item).encode()).hexdigest()[:32]
    return {"view": view, "item": item, "seed_event": seed_event,
            "id": ident_value}


def catalog_for(entries):
    return {"item_filter": None, "coverage_incomplete": False,
            "incomplete": [], "active": entries, "stale": []}


def ready(entries, **kwargs):
    params = {"role": WORKER, "capacity_limit": 10}
    params.update(kwargs)
    return project_ready(catalog_for(entries), **params)


class VisibilityTests(unittest.TestCase):
    def test_worker_open_visible_other_role_hidden_doing_retained(self):
        entries = [
            entry_for(OPEN_MINE, status="open", holder=WORKER,
                      seed="a", ident="a"),
            entry_for(OPEN_UNOWNED, status="open", holder=None,
                      seed="b", ident="b"),
            entry_for(OPEN_OTHER, status="open", holder=OTHER,
                      seed="c", ident="c"),
            entry_for(DOING_MINE, status="doing", holder=WORKER,
                      seed="d", ident="d"),
            entry_for(DOING_OTHER, status="doing", holder=OTHER,
                      seed="e", ident="e"),
        ]
        result = ready(entries)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        got = {item["id"] for item in result["items"]}
        self.assertEqual(got, {OPEN_MINE, OPEN_UNOWNED, DOING_MINE})
        self.assertNotIn(OPEN_OTHER, got)
        self.assertNotIn(DOING_OTHER, got)
        self.assertEqual(result["total"], 3)
        by_id = {item["id"]: item for item in result["items"]}
        self.assertEqual(by_id[DOING_MINE]["status"], "doing")
        self.assertEqual(by_id[DOING_MINE]["holder"], WORKER)


    def test_cursor_is_bound_to_role_visibility(self):
        entries = [
            entry_for(OPEN_MINE, status="open", holder=WORKER,
                      created_at="2026-01-02T00:00:00+00:00", seed="a", ident="a"),
            entry_for(DOING_MINE, status="open", holder=WORKER,
                      created_at="2026-01-03T00:00:00+00:00", seed="b", ident="b"),
            entry_for(OPEN_OTHER, status="open", holder=OTHER,
                      created_at="2026-01-01T00:00:00+00:00", seed="c", ident="c"),
        ]
        worker_page = ready(entries, limit=1)
        self.assertEqual([item["id"] for item in worker_page["items"]], [OPEN_MINE])
        self.assertIsNotNone(worker_page["next_cursor"])

        searcher_full = ready(entries, role=OTHER, limit=10)
        self.assertEqual([item["id"] for item in searcher_full["items"]], [OPEN_OTHER])
        with self.assertRaisesRegex(ConversionError, "role binding"):
            ready(entries, role=OTHER, limit=10, cursor=worker_page["next_cursor"])


class CapacityTests(unittest.TestCase):
    def test_other_role_doing_does_not_consume_worker_capacity(self):
        other_doing = entry_for(DOING_OTHER, status="doing", holder=OTHER,
                                seed="e", ident="e")
        opening = entry_for(OPEN_MINE, status="open", holder=None,
                            seed="a", ident="a")
        result = ready([other_doing, opening], capacity_limit=1)
        self.assertEqual(result["capacity_in_use"], 0)
        self.assertEqual([item["id"] for item in result["items"]], [OPEN_MINE])
        self.assertEqual(result["total"], 1)

    def test_full_capacity_suppresses_open_but_keeps_doing(self):
        doing = entry_for(DOING_MINE, status="doing", holder=WORKER,
                          seed="d", ident="d")
        opening = entry_for(OPEN_MINE, status="open", holder=None,
                            seed="a", ident="a")
        result = ready([doing, opening], capacity_limit=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["capacity_in_use"], 1)
        self.assertEqual([item["id"] for item in result["items"]],
                         [DOING_MINE])
        self.assertEqual(result["total"], 1)

    def test_spare_capacity_keeps_open(self):
        doing = entry_for(DOING_MINE, status="doing", holder=WORKER,
                          seed="d", ident="d")
        opening = entry_for(OPEN_MINE, status="open", holder=None,
                            seed="a", ident="a")
        result = ready([doing, opening], capacity_limit=2)
        self.assertEqual(result["total"], 2)
        self.assertEqual({item["id"] for item in result["items"]},
                         {DOING_MINE, OPEN_MINE})


class OrderingPaginationTests(unittest.TestCase):
    def test_created_at_orders_scrambled_input_and_pages_cleanly(self):
        # Item-id numeric order (0* < a* < f*) differs from timestamps;
        # mid and late share a timestamp to prove the id tie-break too.
        early = "wi_" + "f" * 32
        mid = "wi_" + "0" * 32
        late = "wi_" + "a" * 32
        entries = [
            entry_for(late, status="open", holder=None,
                      created_at="2026-01-02T00:00:00+00:00",
                      seed="l", ident="l"),
            entry_for(early, status="open", holder=None,
                      created_at="2026-01-01T00:00:00+00:00",
                      seed="e", ident="e"),
            entry_for(mid, status="open", holder=None,
                      created_at="2026-01-02T00:00:00+00:00",
                      seed="m", ident="m"),
        ]
        expected = [early, mid, late]
        full = ready(entries, limit=10)
        self.assertEqual([item["id"] for item in full["items"]], expected)
        self.assertEqual(full["total"], 3)
        self.assertFalse(full["truncated"])
        self.assertEqual(full["overflow_count"], 0)
        self.assertIsNone(full["next_cursor"])
        # Input order must not matter.
        reshuffled = ready(list(reversed(entries)), limit=10)
        self.assertEqual([item["id"] for item in reshuffled["items"]],
                         expected)

        first = ready(entries, limit=2)
        self.assertEqual([item["id"] for item in first["items"]],
                         expected[:2])
        self.assertEqual(first["total"], 3)
        self.assertEqual(first["overflow_count"], 1)
        self.assertTrue(first["truncated"])
        self.assertIsNotNone(first["next_cursor"])

        second = ready(list(reversed(entries)), limit=2,
                       cursor=first["next_cursor"])
        self.assertEqual([item["id"] for item in second["items"]],
                         expected[2:])
        self.assertEqual(second["total"], 3)
        self.assertEqual(second["overflow_count"], 0)
        self.assertFalse(second["truncated"])
        self.assertIsNone(second["next_cursor"])

        combined = ([item["id"] for item in first["items"]]
                    + [item["id"] for item in second["items"]])
        self.assertEqual(combined, expected)
        self.assertEqual(len(set(combined)), 3)


if __name__ == "__main__":
    unittest.main()
