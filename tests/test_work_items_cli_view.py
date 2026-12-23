"""Read-only work-items CLI view: open plus newest-closed, no locks or recovery."""
import json
import os
import subprocess
import sys
from unittest.mock import patch

from support import Fixture, ROOT, bind_delivery, forget_ledger
from mizu.cli import parser, execute
from mizu.errors import ConfigError, Denied
from mizu.fs import canonical
from mizu_development.work_bounds import MAX_PAGE_BYTES as MAX_CLOSED_PAGE_BYTES
from mizu_development.work_rows import MAX_ROW_BYTES
from mizu_development.work_bounds import MAX_PAGE_BYTES as MAX_OPEN_PAGE_BYTES
from mizu_development import closed_pages, open_pages, work_current_view


class WorkItemsCliViewTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def make_open(self, title, body="Body text"):
        item = self.store.create(idempotency_key=title, title=title, actor="worker",
                                 description=body)["record"]["work_item"]
        return {"id": item["id"]}, {"work_item": item}, item["id"]

    def make_snapshot(self, run="run-1"):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": run}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run=run, outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def test_parser_defaults(self):
        args = parser().parse_args(["work-items", "sample"])
        self.assertEqual(args.project, "sample")
        self.assertIsNone(args.limit)  # The store owns the default page size.
        self.assertIsNone(args.cursor)
        self.assertIsNone(args.closed)
        self.assertFalse(args.audit)
        self.assertFalse(args.repair)

    def test_parser_custom_values(self):
        args = parser().parse_args(
            ["work-items", "sample", "--limit", "2", "--cursor", "tok", "--closed", "3"])
        self.assertEqual((args.limit, args.cursor, args.closed), (2, "tok", 3))
        audit = parser().parse_args(["work-items", "sample", "--audit", "--repair"])
        self.assertEqual((audit.audit, audit.repair), (True, True))

    def test_execute_uses_read_only_project(self):
        self.make_open("First item")
        seen = {}

        import mizu.project as proj

        real_project = proj.Project

        def spy(config, name, *, read_only=False):
            seen["read_only"] = read_only
            seen["name"] = name
            return real_project(config, name, read_only=read_only)

        with patch("mizu.project.Project", side_effect=spy):
            args = parser().parse_args(["--config", str(self.file), "work-items", "sample"])
            result = execute(args)
        self.assertTrue(seen.get("read_only") is True)
        self.assertEqual(seen.get("name"), "sample")
        self.assertIn("open", result)
        self.assertIn("closed", result)

    def test_execute_audit_is_an_explicit_writable_maintenance_variant(self):
        _, _, item_id = self.make_open("Audited item")
        seen = {}
        import mizu.project as proj
        real_project = proj.Project

        def spy(config, name, *, read_only=False):
            seen["read_only"] = read_only
            return real_project(config, name, read_only=read_only)

        with patch("mizu.project.Project", side_effect=spy):
            result = execute(parser().parse_args(
                ["--config", str(self.file), "work-items", "sample", "--audit"]))
        self.assertTrue(seen.get("read_only") is False)
        self.assertEqual((result["items"], result["consistent"], result["repaired"]), (1, True, False))
        with self.assertRaises(ConfigError):
            execute(parser().parse_args(
                ["--config", str(self.file), "work-items", "sample", "--repair"]))

    def test_process_audit_repair_reports_findings_then_reaudit(self):
        _, _, item_id = self.make_open("Repair audit item")
        original = self.store.current(item_id)
        forget_ledger(self.project.root)
        env = dict(os.environ)
        env["PYTHONPATH"] = (str(ROOT / "src") + os.pathsep + str(ROOT / "tests")
                             + os.pathsep + env.get("PYTHONPATH", ""))

        def audit(*options):
            result = subprocess.run(
                [sys.executable, "-m", "mizu", "--config", str(self.file), "work-items",
                 self.project.name, "--audit", *options],
                cwd=ROOT, capture_output=True, text=True, encoding="utf-8", env=env,
                check=False, timeout=20)
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)

        repaired = audit("--repair")
        self.assertEqual((repaired["items"], repaired["index"], repaired["consistent"],
                          repaired["repaired"]), (1, "missing", False, True))
        verified = audit()
        self.assertEqual((verified["items"], verified["index"], verified["consistent"],
                          verified["repaired"]), (1, "complete", True, False))
        self.assertEqual(self.store.current(item_id), original)

    def test_execute_schema_open_matches_page_open(self):
        _, _, item_id = self.make_open("Open item")
        args = parser().parse_args(["--config", str(self.file), "work-items", "sample"])
        result = execute(args)
        expected_open = self.store.page_open()
        self.assertEqual(result["open"], expected_open)
        self.assertEqual(result["open"]["total"], 1)
        for key in ("items", "total", "cursor", "next_cursor",
                    "overflow_count", "truncated"):
            self.assertIn(key, result["open"])
        row = result["open"]["items"][0]
        for key in ("id", "title", "origin", "status", "rev", "holder",
                    "created_at", "updated_at"):
            self.assertIn(key, row)
        self.assertLessEqual(len(canonical(row)), MAX_ROW_BYTES)
        self.assertLessEqual(len(canonical(result["open"])), MAX_OPEN_PAGE_BYTES)
        self.assertEqual(row["id"], item_id)

    def test_closed_fields_and_newest_first(self):
        stamps = ["2030-02-01T00:00:00+00:00", "2030-03-01T00:00:00+00:00",
                  "2030-01-01T00:00:00+00:00"]
        ids = []
        for index, title in enumerate(["Alpha", "Beta", "Gamma"]):
            _, _, item_id = self.make_open(title)
            ids.append(item_id)
            with patch("mizu_development.lifecycle.now", return_value=stamps[index]):
                if index < 2:
                    self.store.transition(item_id, expected_rev=1, status="dropped",
                                          actor="worker", reason=f"Drop {title}")
                else:
                    snapshot = self.make_snapshot(run=f"run-{index}")
                    self.store.transition(item_id, expected_rev=1, status="doing",
                                          actor="worker")
                    bind_delivery(self.project, item_id, snapshot["id"], expected_rev=2)
                    self.store.transition(item_id, expected_rev=3, status="done",
                                          actor="worker", reason=f"Finish {title}",
                                          snapshot_id=snapshot["id"])
        args = parser().parse_args(
            ["--config", str(self.file), "work-items", "sample", "--closed", "10"])
        result = execute(args)
        closed = result["closed"]
        self.assertEqual(closed["total"], 3)
        self.assertEqual([row["id"] for row in closed["items"]], [ids[1], ids[0], ids[2]])
        self.assertFalse(closed["truncated"])
        self.assertEqual(closed["overflow_count"], 0)
        for row in closed["items"]:
            for key in ("id", "title", "status", "origin", "rev",
                        "updated_at", "actor", "snapshot_id"):
                self.assertIn(key, row)
            self.assertIn(row["status"], ("done", "dropped"))
            if row["status"] == "done":
                self.assertIsInstance(row["snapshot_id"], str)
                self.assertIn("reason_preview", row)
            else:
                self.assertIsNone(row["snapshot_id"])
            if "reason_preview" in row:
                self.assertIn("reason_truncated", row)
            self.assertLessEqual(len(canonical(row)), MAX_ROW_BYTES)
        self.assertLessEqual(len(canonical(closed)), MAX_CLOSED_PAGE_BYTES)
        # done row carries the verified snapshot id
        done_rows = [row for row in closed["items"] if row["status"] == "done"]
        self.assertEqual(len(done_rows), 1)

        seen = []
        cursor = None
        for _ in range(2):
            expected = closed_pages.page(self.store, cursor=cursor, limit=2)
            argv = ["--config", str(self.file), "work-items", "sample", "--closed", "2"]
            argv += ["--closed-cursor", cursor or ""]
            args = parser().parse_args(argv)
            with patch("mizu.work_items.lock", side_effect=AssertionError("read lock")):
                paged = execute(args)
            self.assertEqual(set(paged), {"open", "closed"})
            for row in paged["closed"]["items"]:
                seen.append(row["id"])
            self.assertEqual(paged["closed"], expected)
            cursor = paged["closed"]["next_cursor"]
        self.assertEqual(seen, [ids[2], ids[1], ids[0]])
        self.assertIsNone(cursor)

    def test_process_closed_view_is_plain_page_and_stale_subscription_rejected(self):
        config_text = self.file.read_text(encoding="utf-8")
        self.file.write_text(config_text.replace(
            "[roles.reviewer]", '[roles.reviewer]\nwork_item_events = ["dropped"]', 1),
            encoding="utf-8")
        with self.assertRaises(ConfigError):
            execute(parser().parse_args(["--config", str(self.file), "work-items", "sample"]))
        self.file.write_text(config_text, encoding="utf-8")
        seed = self.store.create(idempotency_key="receipt-process", title="Receipt process",
                                 actor="reviewer")["record"]["work_item"]
        self.store.transition(seed["id"], expected_rev=1, status="dropped",
                              actor="worker", reason="No longer needed")

        def contents():
            return {path.relative_to(self.project.root).as_posix():
                    (path.stat().st_mtime_ns, path.read_bytes())
                    for path in self.project.root.rglob("*") if path.is_file()}

        before = contents()
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
        result = subprocess.run(
            [sys.executable, "-m", "mizu", "--config", str(self.file), "work-items",
             self.project.name, "--closed", "10"],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8", env=env, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(set(output), {"open", "closed"})
        row = next(row for row in output["closed"]["items"] if row["id"] == seed["id"])
        self.assertEqual(row["id"], seed["id"])
        self.assertNotIn("event_acknowledgements", row)
        # A read may advance the derived current-item view; it holds no fact and
        # every record and the index stay untouched.
        after = contents()
        self.assertNotIn(work_current_view.NAME, before)
        self.assertIn(work_current_view.NAME, after)
        after.pop(work_current_view.NAME)
        # Terminal entries live in their own files, one per item; the name is
        # an internal detail, so only the count and the item are checked.
        archive = work_current_view.TERMINAL + "/"
        archived = [path for path in after if path.startswith(archive)]
        self.assertEqual(len(archived), 1)
        self.assertTrue(archived[0].endswith(f".{seed['id']}.json"))
        for path in archived:
            after.pop(path)
        self.assertEqual(after, before)

    def test_closed_limit_zero_counts_without_cursor(self):
        self.make_open("Solo")
        self.store.transition(self.store.page_open()["items"][0]["id"],
                              expected_rev=1, status="dropped",
                              actor="worker", reason="No longer needed")
        args = parser().parse_args(
            ["--config", str(self.file), "work-items", "sample", "--closed", "0"])
        page = execute(args)["closed"]
        self.assertEqual((page["items"], page["total"]), ([], 1))
        args.closed_cursor = ""
        with self.assertRaises(Denied):
            execute(args)

    def test_closed_limit_two_returns_newest_two_with_overflow(self):
        stamps = ["2030-01-01T00:00:00+00:00", "2030-02-01T00:00:00+00:00",
                  "2030-03-01T00:00:00+00:00"]
        ids = []
        for index, title in enumerate(["Alpha", "Beta", "Gamma"]):
            _, _, item_id = self.make_open(title)
            ids.append(item_id)
            with patch("mizu_development.lifecycle.now", return_value=stamps[index]):
                self.store.transition(item_id, expected_rev=1, status="dropped",
                                      actor="worker", reason=f"Drop {title}")
        # Read-only page with limit 2 over 3 closed items: newest two only.
        page = closed_pages.page_readonly(self.store, limit=2)
        self.assertEqual(page["total"], 3)
        self.assertEqual([row["id"] for row in page["items"]], list(reversed(ids))[0:2])
        self.assertEqual(page["overflow_count"], 1)
        self.assertTrue(page["truncated"])
        # Same metadata through the CLI view.
        args = parser().parse_args(
            ["--config", str(self.file), "work-items", "sample", "--closed", "2"])
        result = execute(args)
        closed = result["closed"]
        self.assertEqual(closed["total"], 3)
        self.assertEqual([row["id"] for row in closed["items"]], list(reversed(ids))[0:2])
        self.assertEqual(closed["overflow_count"], 1)
        self.assertTrue(closed["truncated"])

    def test_open_limit_cursor_overflow(self):
        ids = [self.make_open(f"Item {i}")[2] for i in range(4)]
        args = parser().parse_args(
            ["--config", str(self.file), "work-items", "sample",
             "--limit", "2", "--closed", "1"])
        first = execute(args)
        self.assertEqual(len(first["open"]["items"]), 2)
        self.assertEqual(first["open"]["total"], 4)
        self.assertEqual(first["open"]["overflow_count"], 2)
        self.assertTrue(first["open"]["truncated"])
        self.assertIsNotNone(first["open"]["next_cursor"])
        cursor = first["open"]["next_cursor"]
        args2 = parser().parse_args(
            ["--config", str(self.file), "work-items", "sample",
             "--limit", "2", "--cursor", cursor, "--closed", "1"])
        second = execute(args2)
        self.assertEqual(len(second["open"]["items"]), 2)
        self.assertEqual(second["open"]["overflow_count"], 0)
        self.assertFalse(second["open"]["truncated"])
        self.assertIsNone(second["open"]["next_cursor"])
        seen = [row["id"] for row in first["open"]["items"]]
        seen += [row["id"] for row in second["open"]["items"]]
        self.assertEqual(len(set(seen)), 4)
        # Paging past the final row yields no rows but keeps the total.
        from mizu_development.open_pages import cursor_token as _open_cursor_token
        cursor_walk, seen_walk, page = None, [], None
        while True:
            page = open_pages.page(self.store, cursor=cursor_walk, limit=2, readonly=True)
            seen_walk.extend(row["id"] for row in page["items"])
            if not page["truncated"]:
                break
            cursor_walk = page["next_cursor"]
        self.assertEqual(sorted(seen_walk), sorted(ids))
        past = open_pages.page(self.store, cursor=_open_cursor_token(page["items"][-1]), limit=2, readonly=True)
        self.assertEqual(past["items"], [])
        self.assertEqual(past["total"], 4)

    def test_invalid_limits_fail_closed(self):
        for limit in (0, 101, True, "2"):
            with self.subTest(limit=limit), self.assertRaises(Denied):
                open_pages.page(self.store, limit=limit, cursor=None, readonly=True)
        for limit in (-1, 101, True, "1"):
            with self.subTest(limit=limit), self.assertRaises(Denied):
                closed_pages.page_readonly(self.store, limit=limit)
        self.assertEqual(closed_pages.page_readonly(self.store, limit=0)["items"], [])
        with self.assertRaises(Denied):
            open_pages.page(self.store, cursor="bad-cursor", limit=25, readonly=True)

    def test_readonly_does_not_acquire_lock(self):
        self.make_open("Locked check")
        import mizu.work_items as wi
        with patch.object(wi, "lock", side_effect=AssertionError("lock must not be acquired")):
            opened = open_pages.page(self.store, cursor=None, limit=25, readonly=True)
            closed = closed_pages.page_readonly(self.store, limit=10)
        self.assertEqual(opened["total"], 1)
        self.assertEqual(closed["total"], 0)

    def test_readonly_does_not_create_lock_file(self):
        self.make_open("No lock file")
        lock_path = self.project.root / "locks" / "insights.lock"
        try:
            lock_path.unlink()
        except FileNotFoundError:
            pass
        self.assertFalse(lock_path.exists())
        open_pages.page(self.store, cursor=None, limit=25, readonly=True)
        closed_pages.page_readonly(self.store, limit=5)
        self.assertFalse(lock_path.exists())

