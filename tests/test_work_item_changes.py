"""Persistent coalesced work-item cursors: bounded reads, repair and snapshots."""
import json
import os
import subprocess
import sys
from unittest.mock import patch

from support import Fixture, ROOT
from mizu.cli import execute, parser
from mizu.errors import ConfigError, Denied, LimitExceeded
from mizu.fs import canonical
from mizu_development.work_history import WorkItems
from mizu_development import open_pages, work_changes
from mizu_development.work_queue_store import QueueWorkStore


class WorkItemChangesTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.counter = 0

    def item(self, **kwargs):
        self.counter += 1
        return self.store.create(idempotency_key=f"change-{self.counter}", title="Work",
                                 actor="worker", **kwargs)["record"]["work_item"]

    def page(self, **kwargs):
        return work_changes.page(QueueWorkStore(self.project), **kwargs)

    def test_bootstrap_restart_poll_coalescing_and_terminal_rows(self):
        first, second = self.item(), self.item()
        page = self.page(limit=1)
        self.assertTrue(page["has_more"])
        self.assertEqual(page["items"][0]["item"], first)
        self.assertEqual(page, self.page(limit=1))  # Deterministic with no intervening write.
        page = self.page(cursor=page["next_cursor"], limit=1)
        self.assertFalse(page["has_more"])
        self.assertEqual(page["items"][0]["item"], second)
        cursor = page["next_cursor"]
        self.assertEqual(self.page(cursor=cursor)["items"], [])
        self.store.transition(first["id"], expected_rev=1, status="doing", actor="worker")
        self.store.transition(first["id"], expected_rev=2, status="dropped", actor="worker", reason="Done")
        page = self.page(cursor=cursor)
        self.assertEqual([(p["item"]["id"], p["item"]["rev"], p["item"]["status"])
                          for p in page["items"]], [(first["id"], 3, "dropped")])
        self.assertFalse(page["has_more"])

    def test_updates_to_visited_and_unvisited_rows_are_never_lost(self):
        first, second, third = self.item(), self.item(), self.item()
        cursor = self.page(limit=1)["next_cursor"]
        for item, actor in ((first, "worker"), (second, "reviewer")):
            self.store.transition(item["id"], expected_rev=1, status="doing", actor=actor)
        new = self.item()
        seen = {}
        while True:
            page = self.page(cursor=cursor, limit=1)
            seen.update({p["item"]["id"]: p["item"]["rev"] for p in page["items"]})
            cursor = page["next_cursor"]
            if not page["has_more"]:
                break
        # Rows moved after the cursor was issued are still delivered, once,
        # at their latest revision.
        self.assertEqual(seen, {third["id"]: 1, first["id"]: 2,
                                second["id"]: 2, new["id"]: 1})
        # An exhausted cursor is a checkpoint: later changes are not skipped.
        self.assertEqual(self.page(cursor=cursor)["items"], [])
        for item in (first, second, new):
            current = self.store.get(item["id"])
            self.store.transition(item["id"], expected_rev=current["rev"], status="dropped",
                                  actor="worker", reason="Finished")
        self.assertEqual({p["item"]["id"] for p in self.page(cursor=cursor)["items"]},
                         {first["id"], second["id"], new["id"]})

    def test_invalid_cursors_and_limits_fail_closed(self):
        self.item()
        cursor = self.page()["next_cursor"]
        line, fence = cursor.rsplit("|", 1)[0], int(cursor.rsplit("|", 1)[1])
        for value in ("", "wc1." + "a" * 16, "wc2|", "wc2|-1", "wc2| 1", "wc2|1x",
                      f"wc2|{fence + 1}", f"{line}|{fence + 1}", f"wc2|{'0' * 16}|{fence}"):
            with self.subTest(cursor=value), self.assertRaisesRegex(Denied, "full resync"):
                self.page(cursor=value)
        for value in (0, 101, True, "1"):
            with self.subTest(limit=value), self.assertRaises(Denied):
                self.page(limit=value)

    def test_empty_checkpoint_later_creation_and_cas_still_authoritative(self):
        # A persisted empty index can issue a zero checkpoint; a missing one cannot.
        self.store.page_open()
        empty = self.page()
        self.assertEqual(empty["items"], [])
        self.assertFalse(empty["has_more"])
        item = self.item()
        page = self.page(cursor=empty["next_cursor"])
        self.assertEqual(page["items"][0]["item"], item)
        self.store.transition(item["id"], expected_rev=1, status="doing", actor="worker")
        with self.assertRaises(Denied):
            self.store.transition(item["id"], expected_rev=1, status="dropped",
                                  actor="worker", reason="Stale")
        self.assertEqual(self.page(cursor=page["next_cursor"])["items"][0]["item"]["rev"], 2)

    def test_byte_pagination_and_fail_closed_bounds(self):
        for _ in range(4):
            self.item(description="x" * 2000)
        with patch("mizu_development.work_bounds.MAX_PAGE_BYTES", 7000):
            page = self.page(limit=100)
            self.assertTrue(page["has_more"])
            self.assertLessEqual(len(canonical(page)), 7000)
            seen = len(page["items"])
            while page["has_more"]:
                page = self.page(cursor=page["next_cursor"], limit=100)
                seen += len(page["items"])
            self.assertEqual(seen, 4)
        with patch("mizu_development.work_changes.MAX_PROJECTION_BYTES", 1), self.assertRaises(LimitExceeded):
            self.page()

    def test_a_store_view_never_mints_a_cursor_past_an_undelivered_update(self):
        item = self.item()
        store = QueueWorkStore(self.project)
        page = work_changes.page(store, limit=25)
        self.assertEqual(page["items"][0]["item"]["rev"], 1)
        self.store.transition(item["id"], expected_rev=1, status="doing", actor="worker")
        # The reused store view is older than the position that selects the
        # item; the update must still be delivered, not skipped by the cursor.
        page = work_changes.page(store, cursor=page["next_cursor"], limit=25)
        self.assertEqual(page["items"][0]["item"]["rev"], 2)
        self.assertEqual(work_changes.page(store, cursor=page["next_cursor"])["items"], [])

    def test_selected_change_row_does_not_replay_a_long_item_history(self):
        item = self.item()
        current = self.store.transition(item["id"], expected_rev=1, status="doing", actor="worker")
        for index in range(100):
            current = self.store.transition(item["id"], expected_rev=current["rev"],
                                            status="doing", actor="worker", scope=f"revision-{index}")
        with (patch.object(WorkItems, "_history_revisions", side_effect=AssertionError("history scan")),
              patch.object(WorkItems, "_iter_chain", side_effect=AssertionError("full replay"))):
            page = self.page(limit=1)
        row, = page["items"]
        self.assertEqual((row["item"]["id"], row["item"]["rev"]), (item["id"], current["rev"]))

    def test_unchanged_poll_reads_no_history(self):
        self.item()
        cursor = self.page()["next_cursor"]
        # An unchanged poll is answered by the head alone: no inventory
        # scan and no record replay.
        with patch.object(WorkItems, "change_positions", side_effect=AssertionError("scan")), \
                patch.object(WorkItems, "ledger_entries", side_effect=AssertionError("replay")):
            page = self.page(cursor=cursor)
        self.assertEqual(page, {"items": [], "cursor": cursor, "next_cursor": cursor,
                                "has_more": False})

    def test_cli_readonly_contract_and_mode_exclusions(self):
        self.item()
        args = parser().parse_args(["--config", str(self.file), "work-items", self.project.name,
                                   "--changes", "--limit", "1"])
        # Change mode computes no inventory totals and reads no live waits.
        with patch("mizu_development.open_pages.page", side_effect=AssertionError("inventory")), \
                patch("mizu_development.closed_pages.page_readonly", side_effect=AssertionError("inventory")), \
                patch("mizu_development.waits.visible_to_role", side_effect=AssertionError("waits")):
            page = execute(args)
            self.assertEqual(len(page["items"]), 1)
            args = parser().parse_args(["--config", str(self.file), "work-items", self.project.name,
                                       "--change-cursor", page["next_cursor"]])
            self.assertEqual(execute(args)["items"], [])
        for other in ("--audit", "--repair", "--closed", "--closed-cursor"):
            argv = ["--config", str(self.file), "work-items", self.project.name, "--changes", other]
            if other in ("--closed", "--closed-cursor"):
                argv.append("0" if other == "--closed" else "")
            with self.subTest(option=other), self.assertRaises(ConfigError):
                execute(parser().parse_args(argv))

    def test_cli_changes_and_cursor_process_return_exact_readonly_pages(self):
        first, second = self.item(), self.item()
        expected_first = self.page(limit=1)
        expected_second = self.page(cursor=expected_first["next_cursor"], limit=1)
        self.assertTrue(expected_first["has_more"])
        self.assertFalse(expected_second["has_more"])

        def contents():
            return {path.relative_to(self.project.root).as_posix():
                    (path.stat().st_mtime_ns, path.read_bytes())
                    for path in self.project.root.rglob("*") if path.is_file()}

        before = contents()
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")

        def invoke(*options):
            result = subprocess.run(
                [sys.executable, "-m", "mizu", "--config", str(self.file), "work-items",
                 self.project.name, *options],
                cwd=ROOT, capture_output=True, text=True, encoding="utf-8", env=env,
                check=False, timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)

        output_first = invoke("--changes", "--limit", "1")
        self.assertEqual(output_first, expected_first)
        self.assertEqual(output_first["items"][0]["item"]["id"], first["id"])
        output_second = invoke("--change-cursor", output_first["next_cursor"], "--limit", "1")
        self.assertEqual(output_second, expected_second)
        self.assertEqual(output_second["items"][0]["item"]["id"], second["id"])
        self.assertEqual(contents(), before)
