"""Bounded no-wait characterization across store and queue ready projections."""
import copy
import hashlib
import sys
from pathlib import Path
from unittest.mock import patch

from support import Fixture

DEVELOPMENT = Path(__file__).resolve().parents[1] / "examples" / "development"
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from work_ready import project_ready

ROLE = "worker"


def _catalog_entry(item):
    """Represent one store item in the queue projection's normalized principal form."""
    def message_id(label):
        return hashlib.sha256(f"{label}:{item['id']}".encode("utf-8")).hexdigest()[:32]

    view = copy.deepcopy(item)
    view["item"] = item["id"]
    if view.get("holder") is not None:
        view["holder"] = f"role:{view['holder']}"
    return {"item": item["id"], "view": view,
            "seed_event": message_id("seed"), "id": message_id("candidate")}


class NoWaitReadyProjectionParityTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def add_item(self, key, *, holder=None):
        item = self.store.create(idempotency_key=key, title=key,
                                 actor=ROLE)["record"]["work_item"]
        if holder is not None:
            self.store.transition(item["id"], expected_rev=1, status="doing", actor=holder)
        return self.store.get(item["id"])

    def test_role_visibility_capacity_and_first_page_order_match_for_no_wait_items(self):
        entries = [
            self.add_item("open-old"),
            self.add_item("worker-doing", holder=ROLE),
            self.add_item("reviewer-doing", holder="reviewer"),
            self.add_item("open-new"),
        ]
        # The synthetic catalog keeps the candidate set identical on both
        # sides; this compares only no-wait eligibility and selection, not queue
        # extraction, wait evidence, source coverage, or runtime authority.
        catalog = {"item_filter": None, "coverage_incomplete": False,
                   "incomplete": [], "active": [_catalog_entry(item) for item in entries],
                   "stale": []}

        for capacity, expected_total in ((1, 1), (2, 3)):
            with self.subTest(capacity=capacity):
                self.store.doing_limit = capacity
                self.store.doing_limits[ROLE] = capacity
                stored = self.store.page_ready(limit=2, role_name=ROLE)
                projected = project_ready(catalog, role=f"role:{ROLE}",
                                          capacity_limit=capacity, limit=2)

                self.assertEqual(stored["total"], expected_total)
                self.assertEqual(projected["total"], expected_total)
                self.assertEqual(
                    [(row["id"], row["status"]) for row in stored["items"]],
                    [(row["id"], row["status"]) for row in projected["items"]])
                self.assertEqual(stored["overflow_count"], projected["overflow_count"])
                self.assertEqual(stored["truncated"], projected["truncated"])
                self.assertEqual(stored["capacity_in_use"], projected["capacity_in_use"])
                self.assertEqual(stored["capacity_limit"], projected["capacity_limit"])
                self.assertFalse(projected["runtime_parity"])
                self.assertFalse(projected["source_coverage_proved"])
