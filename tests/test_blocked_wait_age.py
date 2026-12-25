"""Blocked age is diagnostic, never replanning or remote failure evidence."""
import datetime as dt
import json
from contextlib import contextmanager
from unittest.mock import patch

from mizu_development import open_pages
from support import external_wait, Fixture
from mizu.errors import Denied
from support import corrupt_history_record
from mizu.runtime import prompt_for, prompt_delta_for

START = dt.datetime(2030, 1, 1, tzinfo=dt.timezone.utc)
CODE = {"kind": "code_change"}


@contextmanager
def clock(seconds):
    stamp = (START + dt.timedelta(seconds=seconds)).isoformat()
    with (patch("mizu_development.work_rows.now", return_value=stamp),
          patch("mizu_development.waits.now", return_value=stamp),
          patch("mizu_development.creation.now", return_value=stamp),
          patch("mizu_development.lifecycle.now", return_value=stamp)):
        yield stamp


class BlockedWaitAgeTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def block(self, key="item", wait=CODE):
        seed = self.store.create(actor="worker", idempotency_key=key, title=key)["record"]["work_item"]
        return self.change(seed, "blocked", wait=wait)

    def change(self, item, status, **kwargs):
        return self.store.transition(item["id"], expected_rev=item["rev"], actor="worker", status=status, **kwargs)

    def test_age_survives_doing_delivery_rebinding_and_resets_only_on_open(self):
        with clock(0) as start:
            item = self.block()
        with clock(3):
            item = self.change(item, "doing")
            for _ in range(2):
                # Rebinding a retained publication must not buy a new wait episode.
                item = self.change(item, "doing", snapshot_id=self.project.snapshots.get()["id"])
        with clock(7):
            item = self.change(item, "blocked", wait=CODE)
            self.assertEqual(item["blocked_since"], start)
            # Holder-only work stays an exact blocked row in the ready set, including
            # in the unscoped ready read.
            self.assertEqual(open_pages.page_ready(self.store)["total"], 1)
        with clock(10**9):
            live = open_pages.blocked_liveness(self.store)["items"][0]
            self.assertEqual((live["state"], live["reason"]), ("pending", "condition_pending"))
            self.assertEqual(live["blocked_age_seconds"], 10**9)
            row, = open_pages.page_ready(self.store, role_name="worker")["items"]
            self.assertEqual(row["status"], "blocked")
            self.assertEqual(row["wait"], item["wait"])
            self.assertEqual(row["blocked_since"], start)
            self.assertEqual(row["blocked_age_seconds"], 10**9)
            self.assertEqual(row["wait_liveness"]["state"], "pending")
            self.assertEqual(open_pages.page_ready(self.store, role_name="reviewer")["total"], 0)
            self.assertEqual(self.store.get(item["id"]), item)
            item = self.change(item, "doing")
            item = self.change(item, "blocked", wait=CODE)
            self.assertEqual(item["blocked_since"], start)
            item = self.change(item, "open")  # Explicit holder action, not age authority.
            self.assertIsNone(item["blocked_since"])
        with clock(10**9 + 1) as reopened:
            item = self.change(item, "blocked", wait=CODE)
            self.assertEqual(item["blocked_since"], reopened)
            self.assertEqual(open_pages.page_ready(self.store)["total"], 1)

    def test_exact_code_change_releases_even_an_ancient_wait(self):
        baseline = self.project.snapshots.get()["code_digest"]
        with clock(0):
            item = self.block()
        self.assertEqual(item["wait"]["digest"], baseline)
        changed = {"id": "e" * 64, "code_digest": "f" * 64}
        with clock(10**9), patch.object(self.store.snapshots, "get", return_value=changed):
            live = open_pages.page_ready(self.store, role_name="worker")["items"][0]["wait_liveness"]
            self.assertEqual(live["state"], "due")
            doing = self.change(item, "doing")
            self.assertEqual(doing["status"], "doing")

    def test_old_doing_episode_can_register_pending_wait_without_forced_open(self):
        with clock(0) as start:
            item = self.block()
            baseline = item["wait"]["digest"]
            item = self.change(item, "doing")
        with clock(10**9), patch.object(self.store.snapshots, "get", return_value={"code_digest": baseline}):
            item = self.change(item, "blocked", wait=external_wait(self.project))
            self.assertEqual(item["blocked_since"], start)
            self.assertEqual(open_pages.page_ready(self.store)["total"], 0)

    def test_clock_rollback_clamps_age(self):
        with clock(0):
            item = self.block(wait=CODE)
        with clock(-1):
            row = open_pages.page(self.store, cursor=None, limit=25, readonly=True)["items"][0]
            self.assertEqual(row["blocked_age_seconds"], 0)
        with clock(10**9):
            self.assertEqual(self.store.get(item["id"])["status"], "blocked")
            state = open_pages.blocked_liveness(self.store)["items"][0]
            self.assertEqual((state["state"], state["blocked_age_seconds"]), ("pending", 10**9))

    def test_ancient_pending_status_full_delta_prompts_and_readonly_pages_do_not_write(self):
        with clock(0):
            item = self.block()
        self.project.status()  # Initialize unrelated check-job status lock before observing writes.
        before = {p.relative_to(self.project.root): p.read_bytes()
                  for p in self.project.root.rglob("*") if p.is_file()}
        with clock(10**9), patch("mizu_development.work_history.lock", side_effect=AssertionError("read-only lock")):
            row = open_pages.page(self.store, cursor=None, limit=25, readonly=True)["items"][0]
            self.assertEqual(row["blocked_age_seconds"], 10**9)
            self.assertEqual(row["status"], "blocked")
            self.assertEqual(row["wait"], item["wait"])
            self.assertNotIn("wait_liveness", row)
            diagnostic = self.project.status()["blocked_work"]
            self.assertEqual(diagnostic["counts"]["pending"], 1)
            blocked, = diagnostic["items"]
            self.assertEqual(blocked["id"], item["id"])
            self.assertEqual(blocked["blocked_age_seconds"], 10**9)
            self.assertEqual(blocked["self_resolvable"], "sole_writer_code_change")
        after = {p.relative_to(self.project.root): p.read_bytes()
                 for p in self.project.root.rglob("*") if p.is_file()}
        self.assertEqual(after, before)
        with clock(10**9):
            context = self.context()
            full = json.loads(prompt_for(context))
            delta = json.loads(prompt_delta_for(context))
            for prompt in (full, delta):
                self.assertEqual(prompt["ready_work"]["total"], 1)
                ready, = prompt["ready_work"]["items"]
                self.assertEqual(ready["status"], "blocked")
                self.assertEqual(ready["wait"], item["wait"])
                self.assertEqual(ready["wait_liveness"]["blocked_age_seconds"], 10**9)
                self.assertEqual(ready["wait_liveness"]["state"], "pending")
                self.assertEqual(ready["wait_liveness"]["self_resolvable"], "sole_writer_code_change")
                self.assertIs(ready["wait_satisfied"], False)
            self.assertEqual(self.store.get(item["id"]), item)

    def test_replay_rejects_a_transition_without_blocked_start(self):
        with clock(0):
            item = self.block()
        with clock(1):
            item = self.change(item, "doing")
        old_form = {key: value for key, value in item.items() if key != "blocked_since"}
        corrupt_history_record(self.project, item["id"], item["rev"], record=old_form)
        with self.assertRaisesRegex(Denied, "missing required blocked_since"):
            self.store.get(item["id"])

    def test_replay_rejects_a_reset_blocked_start(self):
        with clock(0):
            item = self.block()
        with clock(1):
            item = self.change(item, "doing")
        corrupt_history_record(self.project, item["id"], item["rev"], record={**item, "blocked_since": item["updated_at"]})
        with self.assertRaises(Denied):
            self.store.get(item["id"])
        self.assertFalse(open_pages.blocked_liveness(self.store)["coverage_complete"])

    def test_ancient_unknown_wait_stays_blocked_without_forcing_reopen(self):
        with clock(0) as start:
            item = self.block()
        dependency = external_wait(self.project)
        with clock(10**9), patch.object(self.store.snapshots, "get", return_value={}):
            live = next(row for row in open_pages.blocked_liveness(self.store)["items"] if row["id"] == item["id"])
            self.assertEqual(live["state"], "unknown")
            self.assertEqual(live["blocked_age_seconds"], 10**9)
            page = open_pages.page_ready(self.store, role_name="worker")
            self.assertEqual((page["total"], page["unknown_blocked"]), (0, 1))
            self.assertEqual(self.store.get(item["id"]), item)
            item = self.change(item, "doing")
            item = self.change(item, "blocked", wait=dependency)
            self.assertEqual(item["blocked_since"], start)
