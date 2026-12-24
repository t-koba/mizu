"""Atomic claims and history-derived, visibility-only hold age."""
import json
import multiprocessing
from pathlib import Path
from unittest.mock import patch

from mizu_development import open_pages
from support import Fixture, corrupt_history_record, history_record
from mizu.config import load
from mizu.errors import ConfigError, Denied
from mizu.fs import canonical, text_preview
from mizu.project import Project
from mizu.runtime import prompt_delta_for, prompt_for
from mizu_development.work_queue_store import QueueWorkStore
from mizu_development.work_rows import MAX_ROW_BYTES, open_row


# Host synchronization bounds, not product deadlines; no sustained load.
CHILD_WAIT_SECONDS = 60
CHILD_RELEASE_SECONDS = 600


def claim(root, item_id, actor, ready, release, results, config_file):
    from types import SimpleNamespace
    root = Path(root)
    config = load(Path(config_file))
    project = SimpleNamespace(root=root, snapshots=None, config=config,
                              vcs_settings=config.vcs,
                              ci_wait_settings=lambda: config.vcs,
                              ledger=None, settings={}, roles=(),
                              effective_verification_projection=None)
    store = QueueWorkStore(project, queues=config.queues)
    ready.put(actor)
    if not release.wait(CHILD_RELEASE_SECONDS):
        results.put((actor, "timeout"))
        return
    try:
        store.transition(item_id, expected_rev=1, status="doing", actor=actor)
        results.put((actor, "claimed"))
    except Denied as exc:
        results.put((actor, str(exc)))


class WorkItemHoldTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def item(self, key):
        return self.store.create(idempotency_key=key, title=key, actor="worker")["record"]["work_item"]["id"]

    def change(self, item_id, status="doing", **kwargs):
        return self.store.transition(item_id, expected_rev=self.store.get(item_id)["rev"],
                                     status=status, actor=kwargs.pop("actor", "worker"), **kwargs)

    def snapshot(self):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run="hold-test", outcome="done", summary="Delivery",
            verification={"passed": True, "code_digest": captured["code_digest"], "run": "hold-test"})
        self.project.snapshots.publish(snapshot)
        return snapshot

    def race(self, actors):
        context = multiprocessing.get_context("spawn")
        ready, results = context.Queue(), context.Queue()
        release = context.Event()
        items = [self.item(f"race-{index}") for index in range(len(actors))]
        children = [context.Process(target=claim, args=(str(self.project.root), item_id, actor,
                                                       ready, release, results, str(self.file)))
                    for item_id, actor in zip(items, actors)]
        try:
            for child in children:
                child.start()
            for _ in children:
                ready.get(timeout=CHILD_WAIT_SECONDS)
            release.set()
            observed = [results.get(timeout=CHILD_WAIT_SECONDS) for _ in children]
            for child in children:
                child.join(CHILD_WAIT_SECONDS)
                self.assertEqual(child.exitcode, 0)
            return observed, items
        finally:
            release.set()
            for child in children:
                if child.is_alive():
                    child.terminate()
                child.join(CHILD_WAIT_SECONDS)
            ready.close()
            results.close()

    def test_concurrent_same_role_claims_both_succeed_without_slot_gate(self):
        observed, items = self.race(["worker", "worker"])
        self.assertEqual(sum(result == "claimed" for _, result in observed), 2)
        states = [self.store.get(item_id) for item_id in items]
        self.assertEqual(sorted(item["rev"] for item in states), [2, 2])
        self.assertEqual(sum(item["status"] == "doing" for item in states), 2)

    def test_concurrent_distinct_roles_both_claim(self):
        observed, items = self.race(["worker", "reviewer"])
        self.assertEqual(sorted(observed), [("reviewer", "claimed"), ("worker", "claimed")])
        self.assertEqual({self.store.get(item_id)["holder"] for item_id in items}, {"worker", "reviewer"})

    def test_same_status_doing_transfer_succeeds_without_capacity_gate(self):
        worker_item = self.item("worker-held")
        reviewer_item = self.item("reviewer-held")
        self.change(worker_item, actor="worker")
        self.change(reviewer_item, actor="reviewer")

        transferred = self.change(reviewer_item, actor="worker", scope="Worker scope",
                                  reason="Transfer the active hold to worker")
        self.assertEqual(transferred["holder"], "worker")
        self.assertEqual(transferred["status"], "doing")
        self.assertEqual(self.store.get(reviewer_item)["rev"], 3)

        self.change(worker_item, "open")
        retransferred = self.change(worker_item, actor="reviewer", scope="Worker scope",
                                    reason="Transfer the released hold")
        self.assertEqual(retransferred["holder"], "reviewer")

    def test_blocked_and_doing_holdings_coexist_and_stale_rev_is_rejected(self):
        first, second = self.item("first"), self.item("second")
        self.change(first)
        self.change(first, "blocked", wait={"kind": "code_change"})
        self.change(second)
        # No slot gate: a blocked item can be re-held while another hold is active.
        self.change(first)
        self.assertEqual(self.store.get(first)["status"], "doing")
        self.assertEqual(self.store.get(second)["status"], "doing")
        before = self.store.get(first)["rev"]
        with self.assertRaises(Denied):
            self.store.transition(first, expected_rev=before - 1, status="open",
                                  actor="worker")
        self.assertEqual(self.store.get(first)["rev"], before)
        self.assertIsNone(history_record(self.project, first, before + 1))

    def test_many_holdings_allowed_and_same_doing_revisions(self):
        items = [self.item(f"legacy-{i}") for i in range(4)]
        for item_id in items:
            self.change(item_id)
        self.store = Project(self.config, self.project.name).work_items  # Existing four.
        self.assertEqual(self.store.page_open()["total"], 4)
        extra = self.item("extra")
        self.change(extra)
        self.assertEqual(self.store.get(extra)["status"], "doing")
        self.change(items[0], scope="Revised scope", reason="Clarify scope")
        self.change(items[0], "open")
        self.change(items[1], "blocked", wait={"kind": "code_change"})
        self.change(items[2], "dropped", reason="No longer needed")
        snapshot = self.snapshot()
        self.change(items[3], snapshot_id=snapshot["id"])
        self.change(items[3], "done", snapshot_id=snapshot["id"])
        self.assertEqual(self.store.get(extra)["status"], "doing")

    def test_scope_binding_and_rollback_do_not_reset_uninterrupted_age(self):
        item_id = self.item("age")
        start = "2030-01-01T00:00:00+00:00"
        with patch("mizu_development.lifecycle.now", return_value=start):
            self.change(item_id)
        snapshot = self.snapshot()
        # Wall-clock rollback affects updated_at, not the hold's start.
        with patch("mizu_development.lifecycle.now", return_value="2029-12-31T23:00:00+00:00"):
            self.change(item_id, scope="Clarified", reason="Clarify scope")
            self.change(item_id, snapshot_id=snapshot["id"])
        with patch("mizu_development.work_rows.now", return_value="2030-01-02T00:00:00+00:00"):
            view = self.store.explain(item_id)
            self.assertEqual(view["doing_since"], start)
            self.assertEqual(view["doing_age_seconds"], 86400)
            self.assertNotIn("doing_stale", view)
        self.change(item_id, "blocked", wait={"kind": "code_change"})
        with (patch("mizu_development.lifecycle.now", return_value="2030-01-03T00:00:00+00:00"),
              patch("mizu_development.work_rows.now", return_value="2030-01-03T00:00:00+00:00")):
            self.change(item_id)
            view = self.store.projection(item_id)
            self.assertEqual(view["doing_since"], "2030-01-03T00:00:00+00:00")
            self.assertEqual(view["doing_age_seconds"], 0)
            self.assertNotIn("doing_stale", view)

    def test_exact_boundary_future_start_and_timezone_offsets(self):
        item_id = self.item("boundary")
        start = "2030-01-01T09:00:00+09:00"
        with patch("mizu_development.lifecycle.now", return_value=start):
            self.change(item_id)
        for timestamp, age in (
                ("2029-12-31T23:59:59+00:00", 0),
                ("2030-01-01T00:00:00+00:00", 0),
                ("2030-01-01T23:59:59.999999+00:00", 86399),
                ("2030-01-02T00:00:00+00:00", 86400),
                ("2030-01-02T00:00:00.000001+00:00", 86400)):
            with self.subTest(timestamp=timestamp), patch("mizu_development.work_rows.now", return_value=timestamp):
                view = self.store.projection(item_id)
                self.assertEqual(view["doing_age_seconds"], age)
                self.assertNotIn("doing_stale", view)

    def test_age_in_open_readonly_explain_and_full_delta_prompts(self):
        item_id = self.store.create(idempotency_key="age", title="Age",
                                    actor="worker")["record"]["work_item"]["id"]
        start = "2030-01-01T00:00:00+00:00"
        with patch("mizu_development.lifecycle.now", return_value=start):
            self.change(item_id)
        context = self.context()
        signature = open_pages.page_ready(self.store, role_name="worker")["signature"]
        with patch("mizu_development.work_rows.now", return_value="2030-01-02T00:00:00+00:00"):
            self.assertEqual(open_pages.page_ready(self.store, role_name="worker")["signature"], signature)
            views = [self.store.page_open()["items"][0], open_pages.page(self.store, cursor=None, limit=25, readonly=True)["items"][0],
                     self.store.explain(item_id)]
            for prompt in (prompt_for, lambda context: prompt_delta_for(context)):
                opening = json.loads(prompt(context))
                ready = opening["ready_work"]["items"][0]
                self.assertIn("age_seconds", ready)
                views.extend([opening["open_work_items"]["items"][0], ready])
            for view in views:
                self.assertEqual(view["doing_since"], start)
                self.assertEqual(view["doing_age_seconds"], 86400)
                self.assertNotIn("doing_stale", view)
        self.change(item_id, "open")
        view = self.store.explain(item_id)
        self.assertIsNone(view["doing_since"])
        self.assertIsNone(view["doing_age_seconds"])
        self.assertNotIn("doing_stale", view)

    def test_hold_fields_preserve_the_fixed_compact_row_cap(self):
        item = {"id": "wi_" + "1" * 32, "title": "t", "origin": None,
                "status": "doing", "rev": 2, "holder": "worker",
                "created_at": "2030-01-01T00:00:00+00:00",
                "updated_at": "2030-01-01T00:00:00+00:00",
                "description": "\x01" * 565, "scope": "\x01" * 565, "reason": "r" * 1024}
        view = {"doing_since": item["updated_at"], "doing_age_seconds": 0}
        _, row = open_row(item, view)
        self.assertLessEqual(len(canonical(row)), MAX_ROW_BYTES)
        self.assertTrue(row["description_truncated"] or row["scope_truncated"]
                        or row["reason_truncated"])

        # Before hold-age fields, the complete 1024-byte previews fit under
        # the same existing 8192-byte cap; keep that row readable by trimming
        # previews only when the new metadata actually needs the bytes.
        old_row = dict(row)
        for source, preview_key, truncated_key in (
                ("description", "description_preview", "description_truncated"),
                ("scope", "scope_preview", "scope_truncated"),
                ("reason", "reason_preview", "reason_truncated")):
            old_row[preview_key], old_row[truncated_key] = text_preview(item[source], 1024)
        for key in ("doing_since", "doing_age_seconds"):
            old_row.pop(key)
        old_bytes = len(canonical(old_row))
        self.assertLessEqual(old_bytes, MAX_ROW_BYTES)
        self.assertLess(MAX_ROW_BYTES - old_bytes, 100)

    def test_malformed_earlier_timestamp_fails_closed_when_read(self):
        # Reads replay and validate the item's own chain, so a forged age
        # source is refused there; other items keep their bounded reads.
        first = self.item("bad-history")
        self.change(first)
        self.change(first, scope="Revised", reason="Clarify")
        original = history_record(self.project, first, 2)
        for timestamp in ("bad", "2030-01-01T00:00:00", None, 5):
            corrupt_history_record(self.project, first, 2, record={**original, "updated_at": timestamp})
            for read in (lambda: self.store.explain(first), lambda: self.store.get(first),
                         lambda: list(self.store.history(first))):
                with self.subTest(timestamp=timestamp), self.assertRaises(Denied):
                    read()
        corrupt_history_record(self.project, first, 2, record=original)
        self.assertEqual(self.store.get(first)["rev"], 3)

    def test_config_defaults_bounds_overrides_and_threshold(self):
        self.assertFalse(hasattr(self.config.limits, "work_items_doing"))
        self.assertFalse(hasattr(self.config.limits, "work_items_stale_seconds"))
        self.assertFalse(hasattr(self.config.roles["worker"], "work_items_doing"))
        base = "\n".join(line for line in self.file.read_text().splitlines()
                         if not line.startswith(("work_items_doing =", "work_items_stale_seconds =")))
        # The retired doing-age review threshold is rejected as unknown configuration.
        for section, key in (("[limits]\n", "work_items_stale_seconds = 86400"),
                             ("[limits]\n", "work_items_doing = 1"),
                             ("[roles.worker]\n", "work_items_doing = 1")):
            with self.subTest(section=section.strip(), key=key):
                self.file.write_text(base.replace(section, section + key + "\n"))
                with self.assertRaisesRegex(ConfigError, "Unknown keys"):
                    load(self.file)
        store = Project(self.config, self.project.name).work_items
        self.assertFalse(hasattr(store, "doing_limit"))
        self.assertFalse(hasattr(store, "doing_limits"))
        self.assertFalse(hasattr(store, "stale_seconds"))
        first, second, third = [self.item(f"override-{i}") for i in range(3)]
        for item_id in (first, second, third):
            store.transition(item_id, expected_rev=1, status="doing", actor="worker")
        store.transition(third, expected_rev=2, status="doing", actor="reviewer",
                         scope="Scope", reason="Transfer hold")
        with patch("mizu_development.lifecycle.now", return_value="2030-01-01T00:00:00+00:00"):
            store.transition(third, expected_rev=3, status="open", actor="reviewer")
            store.transition(third, expected_rev=4, status="doing", actor="reviewer")
        with patch("mizu_development.work_rows.now", return_value="2030-01-01T00:00:01+00:00"):
            view = store.projection(third)
            self.assertEqual(view["doing_age_seconds"], 1)
            self.assertNotIn("doing_stale", view)
