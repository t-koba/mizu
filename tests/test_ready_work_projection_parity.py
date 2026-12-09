"""Bounded pre-cutover characterization of store and queue-projection ready selectors."""
import copy
import datetime as dt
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


class DeadlineReadyProjectionParityTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.store.doing_limit = 1
        self.store.doing_limits[ROLE] = 1

    def add_waiter(self, key, at):
        item = self.store.create(idempotency_key=key, title=key,
                                 actor=ROLE)["record"]["work_item"]
        self.store.transition(item["id"], expected_rev=1, status="blocked", actor=ROLE,
                              wait={"kind": "deadline", "at": at})
        return self.store.get(item["id"])

    def test_due_and_pending_deadlines_match_store_ready_selection(self):
        current = dt.datetime.now(dt.timezone.utc)
        current_time = current.isoformat(timespec="seconds")
        due_at = (current - dt.timedelta(hours=1)).isoformat(timespec="seconds")
        future_at = (current + dt.timedelta(hours=1)).isoformat(timespec="seconds")
        due = self.add_waiter("due-deadline", due_at)
        pending = self.add_waiter("pending-deadline", future_at)
        # Supply the same complete synthetic candidates; queue extraction is
        # outside this selector comparison.
        catalog = {"item_filter": None, "coverage_incomplete": False,
                   "incomplete": [],
                   "active": [_catalog_entry(item) for item in (due, pending)],
                   "stale": []}

        stored = self.store.page_ready(limit=10, role_name=ROLE)
        projected = project_ready(catalog, role=f"role:{ROLE}", capacity_limit=1,
                                  limit=10, current_time=current_time)

        self.assertEqual([(row["id"], row["status"]) for row in stored["items"]],
                         [(due["id"], "blocked")])
        self.assertEqual([(row["id"], row["status"]) for row in projected["items"]],
                         [(due["id"], "blocked")])
        self.assertEqual((stored["total"], stored["overflow_count"]),
                         (projected["total"], projected["overflow_count"]))
        self.assertEqual((stored["capacity_in_use"], stored["capacity_limit"]),
                         (projected["capacity_in_use"], projected["capacity_limit"]))
        self.assertEqual(projected["wait_outcomes"], {
            "scope": "role_visible_supplied_catalog_waiters", "due": 1,
            "pending": 1, "unsupported": 0})
        self.assertFalse(projected["runtime_parity"])
        self.assertFalse(projected["source_coverage_proved"])


class CodeChangeReadyProjectionParityTests(Fixture):
    OLD_DIGEST = "a" * 64
    CURRENT_DIGEST = "b" * 64
    SNAPSHOT_ID = "f" * 64

    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.store.doing_limit = 1
        self.store.doing_limits[ROLE] = 1

    def add_waiter(self, key, baseline):
        item = self.store.create(idempotency_key=key, title=key,
                                 actor=ROLE)["record"]["work_item"]
        with patch.object(self.store.snapshots, "get",
                          return_value={"code_digest": baseline}):
            self.store.transition(item["id"], expected_rev=1, status="blocked",
                                  actor=ROLE, wait={"kind": "code_change"})
        return self.store.get(item["id"])

    def test_changed_and_matching_digest_waiters_share_ready_selection(self):
        due = self.add_waiter("changed-digest", self.OLD_DIGEST)
        pending = self.add_waiter("matching-digest", self.CURRENT_DIGEST)
        # Supply the same complete synthetic candidates; queue extraction is
        # outside this selector comparison.
        catalog = {"item_filter": None, "coverage_incomplete": False,
                   "incomplete": [],
                   "active": [_catalog_entry(item) for item in (due, pending)],
                   "stale": []}

        def snapshot_lookup(snapshot_id):
            self.assertEqual(snapshot_id, self.SNAPSHOT_ID)
            return {"id": snapshot_id, "code_digest": self.CURRENT_DIGEST}

        with patch.object(self.store.snapshots, "get",
                          return_value={"code_digest": self.CURRENT_DIGEST}):
            stored = self.store.page_ready(limit=10, role_name=ROLE,
                                           writer_roles={ROLE, "reviewer"})
        projected = project_ready(
            catalog, role=f"role:{ROLE}", capacity_limit=1, limit=10,
            current_snapshot_id=self.SNAPSHOT_ID, snapshot_lookup=snapshot_lookup,
            writer_roles=frozenset({ROLE, "reviewer"}))

        self.assertEqual([(row["id"], row["status"]) for row in stored["items"]],
                         [(due["id"], "blocked")])
        self.assertEqual([(row["id"], row["status"]) for row in projected["items"]],
                         [(due["id"], "blocked")])
        self.assertEqual((stored["total"], stored["overflow_count"]),
                         (projected["total"], projected["overflow_count"]))
        self.assertEqual((stored["capacity_in_use"], stored["capacity_limit"]),
                         (projected["capacity_in_use"], projected["capacity_limit"]))
        self.assertEqual(projected["wait_outcomes"], {
            "scope": "role_visible_supplied_catalog_waiters", "due": 1,
            "pending": 1, "unsupported": 0})
        self.assertFalse(projected["runtime_parity"])
        self.assertFalse(projected["source_coverage_proved"])

    def test_pending_single_writer_wait_is_held_open_like_store(self):
        waiter = self.add_waiter("single-writer", self.CURRENT_DIGEST)
        catalog = {"item_filter": None, "coverage_incomplete": False,
                   "incomplete": [], "active": [_catalog_entry(waiter)], "stale": []}
        with patch.object(self.store.snapshots, "get",
                          return_value={"code_digest": self.CURRENT_DIGEST}):
            stored = self.store.page_ready(limit=10, role_name=ROLE,
                                           writer_roles={ROLE})
        projected = project_ready(
            catalog, role=f"role:{ROLE}", capacity_limit=1, limit=10,
            current_snapshot_id=self.SNAPSHOT_ID,
            snapshot_lookup=lambda snapshot_id: {
                "id": snapshot_id, "code_digest": self.CURRENT_DIGEST},
            writer_roles=frozenset({ROLE}))

        self.assertEqual([(row["id"], row["status"]) for row in stored["items"]],
                         [(waiter["id"], "open")])
        self.assertEqual([(row["id"], row["status"]) for row in projected["items"]],
                         [(waiter["id"], "open")])
        self.assertNotIn("wait", stored["items"][0])
        self.assertNotIn("wait", projected["items"][0])
        self.assertEqual((stored["total"], stored["capacity_in_use"],
                          stored["capacity_limit"]),
                         (projected["total"], projected["capacity_in_use"],
                          projected["capacity_limit"]))
        self.assertFalse(projected["runtime_parity"])
        self.assertFalse(projected["source_coverage_proved"])

    def test_held_open_single_writer_wait_remains_capacity_limited(self):
        doing_seed = self.store.create(idempotency_key="doing-slot", title="doing-slot",
                                       actor=ROLE)["record"]["work_item"]
        self.store.transition(doing_seed["id"], expected_rev=1, status="doing", actor=ROLE)
        doing = self.store.get(doing_seed["id"])
        waiter = self.add_waiter("capacity-blocked-single-writer", self.CURRENT_DIGEST)
        catalog = {"item_filter": None, "coverage_incomplete": False,
                   "incomplete": [],
                   "active": [_catalog_entry(doing), _catalog_entry(waiter)],
                   "stale": []}
        with patch.object(self.store.snapshots, "get",
                          return_value={"code_digest": self.CURRENT_DIGEST}):
            stored = self.store.page_ready(limit=10, role_name=ROLE,
                                           writer_roles={ROLE})
        projected = project_ready(
            catalog, role=f"role:{ROLE}", capacity_limit=1, limit=10,
            current_snapshot_id=self.SNAPSHOT_ID,
            snapshot_lookup=lambda snapshot_id: {
                "id": snapshot_id, "code_digest": self.CURRENT_DIGEST},
            writer_roles=frozenset({ROLE}))

        self.assertEqual([(row["id"], row["status"]) for row in stored["items"]],
                         [(doing["id"], "doing")])
        self.assertEqual([(row["id"], row["status"]) for row in projected["items"]],
                         [(doing["id"], "doing")])
        self.assertEqual((stored["total"], stored["capacity_in_use"],
                          stored["capacity_limit"]),
                         (projected["total"], projected["capacity_in_use"],
                          projected["capacity_limit"]))
