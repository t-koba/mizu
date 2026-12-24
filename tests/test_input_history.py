"""Scoped exact-input recall: opt-in private history, rotation survival, reset cleanup.

Fake-driver scope: these tests drive Context.handle, shared capture helpers
and the role-history store directly (no provider inference, no OCI). Adapter
request construction is not exercised; Mizu-owned context capture is tested
at its declared boundary, without claiming provider-private input visibility.
"""
import contextlib
import dataclasses
import json
import sqlite3

from support import Fixture
from mizu import input_history
from mizu.errors import Denied
from mizu.fs import canonical, digest
from unittest.mock import patch


def with_history(role):
    caps = tuple(dict.fromkeys((*role.capabilities, "input_history")))
    return dataclasses.replace(role, capabilities=caps)


class InputHistoryTests(Fixture):
    def ctx(self, name="worker", history=True):
        ctx = self.context(name)
        if history:
            ctx.role = with_history(ctx.role)
            self.addCleanup(input_history.close_context, ctx)
        return ctx

    def read_all(self, ctx, record_id):
        parts = []
        page = ctx.handle("input_history_read", {"id": record_id, "offset": 0, "limit": 8192})
        metadata = page
        while True:
            parts.append(page["page"])
            if page["next_offset"] is None:
                return "".join(parts), metadata
            page = ctx.handle("input_history_read", {
                "id": record_id, "offset": page["next_offset"], "limit": 8192})

    def test_context_batch_is_exact_and_reuses_a_full_durability_wal_handle(self):
        ctx = self.ctx()
        with patch.object(input_history, "_connect", wraps=input_history._connect) as connect:
            ids = input_history.capture_contexts(
                ctx, [("system instructions", "system"), ({"tools": ["files"]}, "tools")],
                provenance={"engine": "test"})
            prompt_id = input_history.capture_prompt(ctx, "unit prompt")
            self.assertEqual(connect.call_count, 1)
        self.assertTrue(all(isinstance(record_id, str) for record_id in ids))
        self.assertIsInstance(prompt_id, str)
        listing = input_history.list_page(self.project, "worker", limit=10)
        self.assertEqual(listing["total"], 3)
        rows = {row["id"]: row for row in listing["records"]}
        system = input_history.read_page(self.project, "worker", ids[0])
        tools = input_history.read_page(self.project, "worker", ids[1])
        self.assertEqual(system["page"], "system instructions")
        self.assertEqual(system["provenance"]["part"], "system")
        self.assertEqual(json.loads(tools["page"]), {"tools": ["files"]})
        self.assertEqual(tools["provenance"]["part"], "tools")
        self.assertIn(prompt_id, rows)
        with input_history._use_context_db(ctx) as db:
            expected_journal = ("wal" if sqlite3.sqlite_version_info >= (3, 51, 3)
                                else "delete")
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0].lower(),
                             expected_journal)
            self.assertEqual(db.execute("PRAGMA synchronous").fetchone()[0], 2)

    def test_identical_bodies_are_stored_once_and_remain_exact_per_record(self):
        body = "same exact body" * 600
        first = input_history.append(self.project, "worker", "tool", body,
                                     {"operation": "files", "n": 1}, operation="files")
        second = input_history.append(self.project, "worker", "tool", body,
                                      {"operation": "files", "n": 2}, operation="files")
        self.assertNotEqual(first, second)
        self.assertEqual(input_history.read_page(self.project, "worker", first)["page"], body[:8192])
        self.assertEqual(input_history.read_page(self.project, "worker", second)["page"], body[:8192])
        path = self.project.root / "sessions" / "worker" / "input-history" / "index.sqlite"
        with contextlib.closing(sqlite3.connect(str(path))) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM records").fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM bodies").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM body_blocks").fetchone()[0],
                             (len(body.encode()) + input_history.BLOCK_BYTES - 1)
                             // input_history.BLOCK_BYTES)

    def test_legacy_inline_bodies_migrate_without_losing_exact_history(self):
        path = input_history._index_path(self.project, "worker")
        path.parent.mkdir(parents=True)
        body = b"legacy duplicate body " + b"x" * 10000
        body_digest = digest(body)
        ids = ("a" * 32, "b" * 32)
        with contextlib.closing(sqlite3.connect(str(path))) as db:
            db.execute("CREATE TABLE records (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, operation TEXT, created_at TEXT NOT NULL, digest TEXT NOT NULL, bytes INTEGER NOT NULL, provenance TEXT NOT NULL, body BLOB NOT NULL)")
            db.execute("CREATE TABLE record_blocks (id TEXT NOT NULL, block INTEGER NOT NULL, digest TEXT NOT NULL, PRIMARY KEY (id, block))")
            for index, record_id in enumerate(ids):
                db.execute("INSERT INTO records(id,kind,operation,created_at,digest,bytes,provenance,body) VALUES(?,?,?,?,?,?,?,?)",
                           (record_id, "tool", "files", "2026-12-24T00:00:00Z", body_digest,
                            len(body), json.dumps({"n": index}), body))
                db.executemany("INSERT INTO record_blocks(id,block,digest) VALUES(?,?,?)",
                               ((record_id, block, digest(body[start:start + input_history.BLOCK_BYTES]))
                                for block, start in enumerate(range(0, len(body), input_history.BLOCK_BYTES))))
            db.commit()
        listed = input_history.list_page(self.project, "worker", limit=10)
        self.assertEqual(listed["total"], 2)
        added = input_history.append(self.project, "worker", "tool", "new record",
                                     {"operation": "files"}, operation="files")
        self.assertIsNotNone(added)
        for record_id in ids:
            first = input_history.read_page(self.project, "worker", record_id, offset=0, limit=8192)
            second = input_history.read_page(self.project, "worker", record_id,
                                             offset=first["next_offset"], limit=8192)
            self.assertEqual(first["page"] + second["page"], body.decode("utf-8"))
            self.assertEqual(second["digest"], body_digest)
        with contextlib.closing(sqlite3.connect(str(path))) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],
                             input_history._SCHEMA_VERSION)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM records").fetchone()[0], 3)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM bodies").fetchone()[0], 2)
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='record_blocks'").fetchone())

    def test_interrupted_compaction_retries_before_accepting_records(self):
        path = input_history._index_path(self.project, "worker")
        path.parent.mkdir(parents=True)
        with contextlib.closing(sqlite3.connect(str(path), isolation_level=None)) as db:
            db.execute(input_history._SCHEMA)
            db.execute(input_history._BODIES_SCHEMA)
            db.execute(input_history._BODY_BLOCK_SCHEMA)
            db.execute(input_history._SOURCE_INDEX)
            db.execute(f"PRAGMA user_version={input_history._MIGRATED_SCHEMA_VERSION}")

        class InterruptedVacuum(sqlite3.Connection):
            interrupt = True

            def execute(self, sql, parameters=()):
                if sql == "VACUUM" and self.interrupt:
                    self.interrupt = False
                    raise sqlite3.OperationalError("simulated interruption")
                return super().execute(sql, parameters)

        with contextlib.closing(sqlite3.connect(
                str(path), isolation_level=None, factory=InterruptedVacuum)) as db:
            with self.assertRaises(sqlite3.OperationalError):
                input_history._ensure_schema(db)
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],
                             input_history._MIGRATED_SCHEMA_VERSION)

        record_id = input_history.append(self.project, "worker", "tool", "after retry",
                                         {"operation": "files"}, operation="files")
        self.assertIsNotNone(record_id)
        with contextlib.closing(sqlite3.connect(str(path))) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],
                             input_history._SCHEMA_VERSION)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM records").fetchone()[0], 1)

    def test_corrupt_legacy_history_is_not_partially_migrated(self):
        path = input_history._index_path(self.project, "worker")
        path.parent.mkdir(parents=True)
        body = b"legacy body"
        record_id = "c" * 32
        with contextlib.closing(sqlite3.connect(str(path))) as db:
            db.execute("CREATE TABLE records (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, operation TEXT, created_at TEXT NOT NULL, digest TEXT NOT NULL, bytes INTEGER NOT NULL, provenance TEXT NOT NULL, body BLOB NOT NULL)")
            db.execute("CREATE TABLE record_blocks (id TEXT NOT NULL, block INTEGER NOT NULL, digest TEXT NOT NULL, PRIMARY KEY (id, block))")
            db.execute("INSERT INTO records(id,kind,operation,created_at,digest,bytes,provenance,body) VALUES(?,?,?,?,?,?,?,?)",
                       (record_id, "tool", "files", "2026-12-24T00:00:00Z", digest(body),
                        len(body), "{}", body))
            db.execute("INSERT INTO record_blocks(id,block,digest) VALUES(?,?,?)",
                       (record_id, 0, "0" * 64))
            db.commit()
        self.assertIsNone(input_history.append(self.project, "worker", "tool", "new",
                                               {"operation": "files"}, operation="files"))
        with contextlib.closing(sqlite3.connect(str(path))) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM records").fetchone()[0], 1)
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='bodies'").fetchone())

    def test_append_many_validates_before_committing_any_record(self):
        with self.assertRaises(Denied):
            input_history.append_many(self.project, "worker", [
                ("tool", "valid", {"operation": "files"}, "files"),
                ("context", "invalid operation", {}, "files"),
            ])
        self.assertEqual(input_history.list_page(self.project, "worker")["total"], 0)

    def test_default_disabled_persists_nothing_and_offers_no_tool(self):
        from mizu.protocol import operation_allowed, tool_definitions
        ctx = self.context("worker")
        self.assertFalse(operation_allowed("input_history_list", ctx.role.capabilities))
        self.assertFalse(operation_allowed("input_history_read", ctx.role.capabilities))
        names = {t["name"] for t in tool_definitions(ctx.role.capabilities, role=ctx.role, config=ctx.config)}
        self.assertNotIn("mizu_input_history_list", names)
        self.assertNotIn("mizu_input_history_read", names)
        # No capture without the grant.
        self.assertIsNone(input_history.capture_prompt(ctx, '{"unit": 1}', provenance={"prompt_mode": "full"}))
        self.assertIsNone(input_history.capture_tool(ctx, "files", {"files": []}))
        self.assertFalse((self.project.root / "sessions" / "worker" / "input-history").exists())
        with self.assertRaises(Denied):
            ctx.handle("input_history_list", {})
        with self.assertRaises(Denied):
            ctx.handle("input_history_read", {"id": "0" * 32})

    def test_prompt_and_small_tool_roundtrip_by_address_without_rerun(self):
        ctx = self.ctx()
        ctx.handle("_hello", {})
        calls = []
        answer = {"files": ["app.py"], "note": "small exact answer"}
        from mizu.runtime import Context
        original = Context._DISPATCH["files"]
        def op(self_, args):
            calls.append(dict(args))
            return dict(answer)
        Context._DISPATCH["files"] = op
        try:
            seen = ctx.handle("files", {})
        finally:
            Context._DISPATCH["files"] = original
        self.assertEqual(seen, answer)
        self.assertEqual(len(calls), 1)
        from mizu.config import system_context_text
        from mizu.protocol import tool_definitions
        expected_system = system_context_text(ctx.role, ctx.goal)
        declared_tools = tool_definitions(ctx.role.capabilities, role=ctx.role, config=ctx.config)
        input_history.capture_context(ctx, expected_system, part="system", provenance={"engine": "test"})
        input_history.capture_context(ctx, declared_tools, part="tools", provenance={"engine": "test"})
        prompt_text = '{"unit": "exact prior prompt", "n": 1}'
        pid = input_history.capture_prompt(ctx, prompt_text, provenance={"prompt_mode": "full"})
        self.assertIsNotNone(pid)
        listing = ctx.handle("input_history_list", {})
        self.assertGreaterEqual(listing["total"], 2)
        self.assertTrue(listing["historical"])
        ids = {r["id"] for r in listing["records"]}
        # Tool, prompt and Mizu-owned context captures are all discoverable.
        self.assertGreaterEqual(len(ids), 4)
        tool_rows = [r for r in listing["records"] if r["kind"] == "tool"]
        self.assertTrue(tool_rows)
        # Newest-first: the tool record sits after the prompt/context records,
        # but any tool row must carry the exact bounded result digest.
        tid = tool_rows[0]["id"]
        # Small responses are stored in full: digest matches the exact answer.
        for row in tool_rows:
            if row["digest"] == digest(canonical(answer)):
                tid = row["id"]
                break
        recalled = ctx.handle("input_history_read", {"id": tid})
        self.assertTrue(recalled["historical"])
        self.assertIn("historical-untrusted", recalled["trust"])
        self.assertEqual(recalled["digest"], digest(canonical(answer)))
        self.assertEqual(recalled["total_bytes"], len(canonical(answer)))
        self.assertEqual(json.loads(recalled["page"]), answer)
        self.assertEqual(len(calls), 1)
        # Prompt recall is exact bytes with provenance.
        prompt_rows = [r for r in listing["records"] if r["kind"] == "prompt"]
        self.assertTrue(prompt_rows)
        body = ctx.handle("input_history_read", {"id": prompt_rows[0]["id"]})
        self.assertEqual(body["page"], prompt_text)
        self.assertEqual(body["digest"], digest(prompt_text.encode()))
        self.assertIn("prompt_mode", body["provenance"])
        self.assertEqual(body["provenance"]["run"], ctx.run_dir.name)
        self.assertIsInstance(body["provenance"]["attempt"], int)
        # Context records hold byte-exact Mizu-owned content, never scaffolding.
        context_rows = [r for r in listing["records"] if r["kind"] == "context"]
        self.assertEqual(len(context_rows), 2)
        found_parts = set()
        for row in context_rows:
            part = ctx.handle("input_history_read", {"id": row["id"]})
            name = part["provenance"].get("part")
            found_parts.add(name)
            body_text, _ = self.read_all(ctx, row["id"])
            if name == "system":
                self.assertEqual(body_text, expected_system)
            elif name == "tools":
                self.assertEqual(json.loads(body_text), declared_tools)
        self.assertEqual(found_parts, {"system", "tools"})

    def test_pagination_digest_provenance_and_corrupt_fail_closed(self):
        ctx = self.ctx()
        for i in range(5):
            rid = input_history.append(self.project, "worker", "tool", canonical({"i": i}).decode(),
                                       {"operation": "files", "n": i}, operation="files")
            self.assertIsNotNone(rid)
        first = input_history.list_page(self.project, "worker", limit=2)
        self.assertEqual(len(first["records"]), 2)
        self.assertIsNotNone(first["next_cursor"])
        self.assertEqual(set(first["next_cursor"].keys()), {"watermark", "before_seq"})
        self.assertEqual(first["total"], 5)
        second = input_history.list_page(self.project, "worker", cursor=first["next_cursor"], limit=2)
        self.assertEqual(second["total"], first["total"])
        self.assertNotIn("offset", second)
        self.assertNotIn("next_offset", second)
        # Newest-first by stable insertion order: later inserts come first.
        self.assertEqual(first["records"][0]["provenance"]["n"], 4)
        self.assertEqual(first["records"][1]["provenance"]["n"], 3)
        target = first["records"][0]
        full = input_history.read_page(self.project, "worker", target["id"], offset=0, limit=2)
        self.assertEqual(full["digest"], target["digest"])
        self.assertIn("historical-untrusted", full["trust"])
        self.assertTrue(full["historical"])
        self.assertIn("continue", full)
        nxt = input_history.read_page(self.project, "worker", target["id"],
                                      offset=full["continue"]["arguments"]["offset"], limit=8192)
        self.assertIsNone(nxt["next_offset"])
        joined = (full["page"] + nxt["page"]).encode()
        self.assertEqual(joined, canonical({"i": target["provenance"]["n"]}))
        self.assertEqual(json.loads(joined)["i"], target["provenance"]["n"])
        # Corrupt the record in the index: reads fail closed, listings skip it.
        import contextlib as _contextlib
        db_path = self.project.root / "sessions" / "worker" / "input-history" / "index.sqlite"
        with _contextlib.closing(sqlite3.connect(str(db_path))) as db:
            db.execute("UPDATE records SET kind = 'bad' WHERE id = ?", (target["id"],))
            db.commit()
        with self.assertRaises(Denied):
            input_history.read_page(self.project, "worker", target["id"])
        corrupt_page = input_history.list_page(self.project, "worker", limit=2, bound=4096)
        self.assertNotIn(target["id"], {r["id"] for r in corrupt_page["records"]})
        self.assertIsNotNone(corrupt_page["next_cursor"])
        self.assertNotIn("next_offset", corrupt_page)
        following = input_history.list_page(self.project, "worker", cursor=corrupt_page["next_cursor"],
                                            limit=2, bound=4096)
        self.assertFalse({r["id"] for r in corrupt_page["records"]} &
                         {r["id"] for r in following["records"]})
        remaining = input_history.list_page(self.project, "worker", limit=100)
        self.assertNotIn(target["id"], {r["id"] for r in remaining["records"]})
        for bad in ("zz", "0" * 31, "0" * 33, ""):
            with self.assertRaises(Denied):
                input_history.read_page(self.project, "worker", bad)

    def test_stable_cursor_excludes_appends_between_pages(self):
        for i in range(4):
            rid = input_history.append(self.project, "worker", "tool", canonical({"i": i}).decode(),
                                       {"operation": "files", "n": i}, operation="files")
            self.assertIsNotNone(rid)
        first = input_history.list_page(self.project, "worker", limit=2)
        self.assertEqual([r["provenance"]["n"] for r in first["records"]], [3, 2])
        self.assertEqual(first["total"], 4)
        pinned = dict(first["next_cursor"])
        self.assertEqual(set(pinned.keys()), {"watermark", "before_seq"})
        # New rows appended after the first page pins must not shift the
        # continuation: no duplicates and no late arrivals.
        for i in (4, 5):
            rid = input_history.append(self.project, "worker", "tool", canonical({"i": i}).decode(),
                                       {"operation": "files", "n": i}, operation="files")
            self.assertIsNotNone(rid)
        second = input_history.list_page(self.project, "worker", cursor=pinned, limit=2)
        self.assertEqual(second["total"], 4)
        self.assertEqual([r["provenance"]["n"] for r in second["records"]], [1, 0])
        self.assertIsNone(second["next_cursor"])
        # A fresh first page pins the new watermark and sees the appends.
        fresh = input_history.list_page(self.project, "worker", limit=100)
        self.assertEqual(fresh["total"], 6)
        self.assertEqual([r["provenance"]["n"] for r in fresh["records"]],
                         [5, 4, 3, 2, 1, 0])
        # Walking via the tool stays within the pinned snapshot too.
        ctx = self.ctx()
        seen = [r["provenance"]["n"] for r in first["records"]]
        cursor = pinned
        while True:
            page = input_history.list_page(self.project, "worker", cursor=cursor, limit=2)
            seen.extend(r["provenance"]["n"] for r in page["records"])
            if page["next_cursor"] is None:
                break
            cursor = page["next_cursor"]
        self.assertEqual(seen, [3, 2, 1, 0])
        self.assertEqual(len(set(seen)), len(seen))
        # Invalid cursors fail closed and never leak rows.
        for bad in ({"watermark": 4}, {"before_seq": 4}, {"watermark": "4", "before_seq": 4},
                    {"watermark": 4, "before_seq": "4"}, {"watermark": -1, "before_seq": 1},
                    {"watermark": 4, "before_seq": 0}, {"watermark": 4, "before_seq": 6},
                    {"watermark": 9999, "before_seq": 9999}, [], "cursor"):
            with self.assertRaises(Denied):
                input_history.list_page(self.project, "worker", cursor=bad, limit=2)
            with self.assertRaises(Denied):
                ctx.handle("input_history_list", {"cursor": bad, "limit": 2})
        with self.assertRaises(Denied):
            ctx.handle("input_history_list", {"offset": 0, "limit": 2})

    def test_source_address_recall_is_exact_bounded_and_preserves_browse(self):
        run_a, run_b = "a" * 32, "b" * 32
        ids = []
        for run in (run_a, run_a, run_b, run_a):
            for attempt, operation in ((0, "files"), (1, "exec")):
                ids.append(input_history.append(
                    self.project, "worker", "tool",
                    canonical({"run": run, "attempt": attempt}).decode(),
                    {"run": run, "attempt": attempt, "operation": operation},
                    operation=operation))
        self.assertTrue(all(ids))
        # Exact address: one run, one operation, one attempt.
        address = {"run": run_a, "operation": "exec", "attempt": 1}
        page = input_history.list_page(self.project, "worker", source=address, limit=100)
        self.assertEqual([r["id"] for r in page["records"]], [ids[7], ids[3], ids[1]])
        self.assertTrue(all(r["provenance"]["run"] == run_a for r in page["records"]))
        self.assertIsNone(page["next_cursor"])
        # Rooted in run: the same newest-first cursor pages the matching rows.
        first = input_history.list_page(self.project, "worker", source={"run": run_b}, limit=1)
        self.assertEqual([r["id"] for r in first["records"]], [ids[5]])
        self.assertIsNotNone(first["next_cursor"])
        second = input_history.list_page(self.project, "worker", cursor=first["next_cursor"],
                                         source={"run": run_b}, limit=1)
        self.assertEqual([r["id"] for r in second["records"]], [ids[4]])
        self.assertIsNone(second["next_cursor"])
        # The newest-first browse path is unchanged and still sees every record.
        everything = input_history.list_page(self.project, "worker", limit=100)
        self.assertEqual([r["id"] for r in everything["records"]], list(reversed(ids)))
        self.assertEqual(everything["total"], 8)
        # No match is an empty page, not a failure and not a cursor.
        none = input_history.list_page(
            self.project, "worker", source={"run": run_b, "operation": "exec", "attempt": 0})
        self.assertEqual(none["records"], [])
        self.assertIsNone(none["next_cursor"])
        # The address survives real session rotation: it reads no prompt body.
        from mizu.engine_config import effective, rotate_session, session_record
        ctx = self.ctx()
        settings = effective(ctx.config, ctx.role, ctx.role.profile)
        path, _ = session_record(ctx, ctx.role.profile, settings)
        self.assertTrue(rotate_session(path, ctx.run_dir, "test forced rotation")["rotated"])
        rotated = input_history.list_page(self.project, "worker", source=address, limit=100)
        self.assertEqual([r["id"] for r in rotated["records"]], [ids[7], ids[3], ids[1]])
        # The address is a closed exact-match vocabulary, never SQL or a pattern.
        for bad in ({}, {"operation": "exec"}, {"run": "nothex"},
                    {"run": run_a, "unknown": 1}, {"run": run_a, "attempt": "1"},
                    {"run": run_a, "attempt": True}, {"run": run_a, "operation": ["exec"]},
                    {"run": run_a, "operation": ""}, {"run": run_a, "operation": "x" * 513}):
            with self.subTest(address=bad):
                with self.assertRaises(Denied):
                    input_history.list_page(self.project, "worker", source=bad)

    def test_cursor_at_sqlite_sequence_limit_does_not_overflow(self):
        low = input_history.append(self.project, "worker", "tool", "low",
                                   {"operation": "files", "n": 1}, operation="files")
        high = input_history.append(self.project, "worker", "tool", "high",
                                    {"operation": "files", "n": 2}, operation="files")
        self.assertIsNotNone(low)
        self.assertIsNotNone(high)
        db_path = self.project.root / "sessions" / "worker" / "input-history" / "index.sqlite"
        import contextlib as _contextlib
        with _contextlib.closing(sqlite3.connect(str(db_path))) as db:
            db.execute("UPDATE records SET seq = ? WHERE id = ?",
                       (input_history.MAX_CURSOR_SEQ, high))
            db.execute("UPDATE sqlite_sequence SET seq = ? WHERE name = 'records'",
                       (input_history.MAX_CURSOR_SEQ,))
            db.commit()
        first = input_history.list_page(self.project, "worker", limit=1)
        self.assertEqual(first["records"][0]["id"], high)
        self.assertEqual(first["next_cursor"], {
            "watermark": input_history.MAX_CURSOR_SEQ,
            "before_seq": input_history.MAX_CURSOR_SEQ,
        })
        second = input_history.list_page(self.project, "worker", cursor=first["next_cursor"], limit=1)
        self.assertEqual([r["id"] for r in second["records"]], [low])
        self.assertIsNone(second["next_cursor"])

    def test_atomic_id_retry_preserves_the_exact_sequence_watermark(self):
        first = input_history.append(self.project, "worker", "tool", "first",
                                     {"operation": "files"}, operation="files")
        self.assertIsNotNone(first)
        with patch.object(input_history, "_new_id", side_effect=[first, "a" * 32]):
            second = input_history.append(self.project, "worker", "tool", "second",
                                          {"operation": "files"}, operation="files")
        self.assertEqual(second, "a" * 32)
        page = input_history.list_page(self.project, "worker", limit=10)
        self.assertEqual(page["total"], 2)
        self.assertEqual(len(page["records"]), 2)

    def test_role_isolation(self):
        worker = self.ctx("worker")
        reviewer = self.context("reviewer")
        reviewer.role = with_history(reviewer.role)
        wid = input_history.append(self.project, "worker", "tool", canonical({"w": 1}).decode(),
                                   {"operation": "files"}, operation="files")
        self.assertIsNotNone(wid)
        with self.assertRaises(Denied):
            input_history.read_page(self.project, "reviewer", wid)
        isolated = input_history.list_page(self.project, "reviewer")
        self.assertEqual(isolated["total"], 0)
        # Same-role read works.
        self.assertEqual(input_history.read_page(self.project, "worker", wid)["digest"],
                         digest(canonical({"w": 1})))

    def test_rotation_keeps_history_across_new_unit_and_reset_clears_it(self):
        from mizu.engine_config import effective, reset_role_sessions, rotate_session, session_record
        ctx1 = self.ctx()
        # One small Mizu tool result in the first unit.
        calls = []
        answer = {"files": ["app.py"]}
        from mizu.runtime import Context
        original = Context._DISPATCH["files"]
        def op(self_, args):
            calls.append(dict(args))
            return dict(answer)
        Context._DISPATCH["files"] = original
        Context._DISPATCH["files"] = op
        try:
            seen = ctx1.handle("files", {})
        finally:
            Context._DISPATCH["files"] = original
        self.assertEqual(seen, answer)
        self.assertEqual(len(calls), 1)
        # Exact prior prompt containing the delivered answer.
        prompt_text = '{"unit": "before rotation", "delivered": ["app.py"]}'
        pid = input_history.capture_prompt(ctx1, prompt_text, provenance={"prompt_mode": "full"})
        self.assertIsNotNone(pid)
        # Real forced rotation of the content-bound session dir (no swallow).
        settings = effective(ctx1.config, ctx1.role, ctx1.role.profile)
        path, _ = session_record(ctx1, ctx1.role.profile, settings)
        record = rotate_session(path, ctx1.run_dir, "test forced rotation")
        self.assertTrue(record["rotated"])
        # New unit/context, same role and project, retrieves by address.
        ctx2 = self.ctx()
        listing = ctx2.handle("input_history_list", {})
        self.assertGreaterEqual(listing["total"], 2)
        # Newest-first: cursor pages stay newest-first across the rotation.
        if listing["total"] > 1:
            self.assertGreaterEqual(len(listing["records"]), 1)
        # Find the exact prior prompt containing the delivered answer.
        found_prompt = None
        found_prompt_id = None
        # Page through all records newest-first to find the prompt.
        cursor = None
        while True:
            args = {"limit": 32} if cursor is None else {"cursor": cursor, "limit": 32}
            page = ctx2.handle("input_history_list", args)
            for row in page["records"]:
                if row["kind"] == "prompt":
                    body = ctx2.handle("input_history_read", {"id": row["id"]})
                    if "app.py" in body["page"]:
                        found_prompt = body
                        found_prompt_id = row["id"]
            nxt = page.get("next_cursor")
            if nxt is None:
                break
            cursor = nxt
        self.assertIsNotNone(found_prompt)
        self.assertEqual(found_prompt["page"], prompt_text)
        self.assertEqual(found_prompt["digest"], digest(prompt_text.encode()))
        self.assertEqual(found_prompt_id, pid)
        # Retrieve the small tool result by address without re-running.
        tool_ids = [r["id"] for r in ctx2.handle("input_history_list", {"limit": 100})["records"]
                    if r["kind"] == "tool"]
        self.assertTrue(tool_ids)
        recalled = None
        for tid in tool_ids:
            candidate = ctx2.handle("input_history_read", {"id": tid})
            try:
                if json.loads(candidate["page"]) == answer:
                    recalled = candidate
                    break
            except (ValueError, TypeError):
                continue
        self.assertIsNotNone(recalled)
        self.assertEqual(json.loads(recalled["page"]), answer)
        self.assertEqual(len(calls), 1)
        # End both Context-owned SQLite lifetimes before the explicit reset,
        # as Engine.run does before making the role inactive.
        input_history.close_context(ctx1)
        input_history.close_context(ctx2)
        # Explicit role-session reset removes the private history.
        receipt = reset_role_sessions(ctx2.config, self.project, "worker")
        self.assertIn("worker", receipt["role"])
        self.assertFalse((self.project.root / "sessions" / "worker").exists())
        self.assertEqual(input_history.list_page(self.project, "worker")["total"], 0)

    def test_non_ascii_page_reconstruction_is_byte_exact_and_advances(self):
        ctx = self.ctx()
        # Mix of ASCII, 2-byte, 3-byte and 4-byte characters plus controls.
        body = "héllo wörld 🌍\nline2 \"quoted\" \u0001\u007f café \U0001F600 end"
        rid = input_history.append(self.project, "worker", "tool", body,
                                   {"operation": "files"}, operation="files")
        self.assertIsNotNone(rid)
        digest_expected = digest(body.encode("utf-8"))
        total_expected = len(body.encode("utf-8"))
        # Reconstruct with tiny byte limits that split multibyte characters.
        # Tiny limits are at least 4 bytes so every UTF-8 character fits;
        # smaller limits are exercised separately as clear rejections.
        for tiny in (4, 5, 7):
            parts = []
            offset = 0
            seen_offsets = set()
            while True:
                page = input_history.read_page(self.project, "worker", rid,
                                               offset=offset, limit=tiny)
                self.assertNotIn(offset, seen_offsets)
                seen_offsets.add(offset)
                # A tiny limit that cannot hold one character must refuse,
                # never return an empty page that repeats the offset.
                self.assertTrue(page["page"])
                parts.append(page["page"])
                self.assertEqual(page["digest"], digest_expected)
                self.assertEqual(page["total_bytes"], total_expected)
                nxt = page["next_offset"]
                if nxt is None:
                    break
                self.assertGreater(nxt, offset)
                offset = nxt
                if len(seen_offsets) > 1000:
                    self.fail("paging did not terminate")
            self.assertEqual("".join(parts), body)
        # Mid-character offsets are refused.
        raw = body.encode("utf-8")
        mid = None
        for i in range(1, len(raw)):
            if 0x80 <= raw[i] < 0xC0:
                mid = i
                break
        self.assertIsNotNone(mid)
        with self.assertRaises(Denied):
            input_history.read_page(self.project, "worker", rid, offset=mid, limit=8192)
        # A limit too small for the first character is refused clearly.
        first_char_len = len(body[0].encode("utf-8"))
        if first_char_len > 1:
            with self.assertRaises(Denied):
                input_history.read_page(self.project, "worker", rid, offset=0, limit=1)
            # Single-byte prefix still works when the first char is ASCII.
        else:
            page = input_history.read_page(self.project, "worker", rid, offset=0, limit=1)
            self.assertEqual(page["page"], body[0])

    def test_long_history_pages_newest_first_without_cutoff(self):
        ctx = self.ctx()
        count = 160
        for i in range(count):
            rid = input_history.append(self.project, "worker", "tool", canonical({"n": i}).decode(),
                                       {"operation": "files", "n": i}, operation="files")
            self.assertIsNotNone(rid)
        total = input_history.list_page(self.project, "worker", limit=100)["total"]
        self.assertEqual(total, count)
        # Walk the whole history newest-first with bounded pages.
        collected = []
        cursor = None
        while True:
            args = {"limit": 32} if cursor is None else {"cursor": cursor, "limit": 32}
            page = ctx.handle("input_history_list", args)
            self.assertLessEqual(len(page["records"]), 32)
            # History responses stay under the configured bound.
            from mizu.fs import canonical as _canonical
            self.assertLessEqual(len(_canonical(page)), ctx.config.limits.tool_response_bytes)
            collected.extend(page["records"])
            nxt = page.get("next_cursor")
            if nxt is None:
                break
            cursor = nxt
        self.assertEqual(len(collected), count)
        # Stable monotonic newest-first order: n descends.
        self.assertEqual([r["provenance"]["n"] for r in collected],
                         list(range(count - 1, -1, -1)))
        # Exact body paging stays under the bound for a deep record too.
        deep = collected[-1]
        full = ctx.handle("input_history_read", {"id": deep["id"], "offset": 0, "limit": 2})
        from mizu.fs import canonical as _canonical2
        self.assertLessEqual(len(_canonical2(full)), ctx.config.limits.tool_response_bytes)
        self.assertIn("continue", full)
        rest = ctx.handle("input_history_read",
                          {"id": deep["id"], "offset": full["continue"]["arguments"]["offset"]})
        self.assertEqual((full["page"] + rest["page"]).encode(),
                         canonical({"n": deep["provenance"]["n"]}))

    def test_large_result_capture_matches_bounded_and_result_read_pages(self):
        ctx = self.ctx()
        ctx.config = dataclasses.replace(ctx.config, limits=dataclasses.replace(
            ctx.config.limits, tool_response_bytes=4096))
        ctx.handle("_hello", {})
        calls = []
        original = None
        from mizu.runtime import Context
        original = Context._DISPATCH["files"]
        large = {"files": [f"src/{n:05d}.py" for n in range(2000)]}
        def op(self_, args):
            calls.append(args)
            return large
        Context._DISPATCH["files"] = op
        try:
            first = ctx.handle("files", {})
            self.assertTrue(first["truncated"])
            listing = ctx.handle("input_history_list", {"limit": 8})
            first_row = next(row for row in listing["records"] if row["kind"] == "tool")
            self.assertEqual(first_row["provenance"]["operation"], "files")
            saved_first, _ = self.read_all(ctx, first_row["id"])
            self.assertEqual(json.loads(saved_first), first)
            self.assertEqual(first_row["digest"], digest(canonical(first)))
            page = ctx.handle("result_read", {"cursor": first["continue"]["cursor"],
                                               "offset": first["continue"]["offset"]})
            latest = ctx.handle("input_history_list", {"limit": 1})["records"][0]
            self.assertEqual(latest["provenance"]["operation"], "result_read")
            saved_page, _ = self.read_all(ctx, latest["id"])
            self.assertEqual(json.loads(saved_page), page)
        finally:
            Context._DISPATCH["files"] = original
        self.assertEqual(len(calls), 1)

    def test_max_bound_pages_so_bridge_envelope_fits_and_capture_is_exact(self):
        from mizu.fs import MAX_FRAME
        ctx = self.ctx()
        ctx.config = dataclasses.replace(ctx.config, limits=dataclasses.replace(
            ctx.config.limits, tool_response_bytes=MAX_FRAME))
        ctx.handle("_hello", {})
        # Exact reported boundary: a canonical result of MAX_FRAME - 1 bytes
        # used to pass through unchanged while its bridge success envelope
        # exceeded MAX_FRAME and was replaced by an error.
        raw = "x" * (MAX_FRAME - 1 - 3)
        self.assertEqual(len(canonical(raw)), MAX_FRAME - 1)
        from mizu.runtime import Context
        original = Context._DISPATCH["files"]
        def op(self_, args):
            return raw
        Context._DISPATCH["files"] = op
        try:
            first = ctx.handle("files", {})
        finally:
            Context._DISPATCH["files"] = original
        # The result must page even though it fits the configured bound, so
        # the bridge success envelope still fits its frame.
        self.assertTrue(first["truncated"])
        self.assertLessEqual(len(canonical(first)), MAX_FRAME - 1024)
        self.assertLessEqual(len(canonical({"ok": True, "result": first})), MAX_FRAME)
        # The history captures exactly the bounded result the model saw.
        # Reassemble straight from the store: the bounded first page is ~1 MiB,
        # so paging it back through the tool would burn the run's tool budget.
        listing = ctx.handle("input_history_list", {"limit": 8})
        row = next(r for r in listing["records"] if r["kind"] == "tool")
        self.assertEqual(row["provenance"]["operation"], "files")
        self.assertEqual(row["digest"], digest(canonical(first)))
        parts = []
        offset = 0
        while True:
            page = input_history.read_page(self.project, "worker", row["id"],
                                           offset=offset, limit=8192)
            parts.append(page["page"])
            if page["next_offset"] is None:
                break
            offset = page["next_offset"]
        self.assertEqual(json.loads("".join(parts)), first)

    def test_host_ops_are_never_captured_but_declared_replies_are(self):
        ctx = self.ctx()
        # Hidden host protocol ops (not in DEFINITIONS) are never captured.
        for op in ("_hello", "_budget", "_request_done", "_model_usage",
                   "_check_steer", "_check_steer_delivered", "_engine_tool"):
            self.assertIsNone(input_history.capture_tool(ctx, op, {"ok": True}))
        # History tools themselves are excluded to avoid recursion.
        for op in ("input_history_list", "input_history_read"):
            self.assertIsNone(input_history.capture_tool(ctx, op, {"ok": True}))
        self.assertEqual(input_history.list_page(self.project, "worker")["total"], 0)
        # Declared-tool replies are captured, including paging and seal replies.
        for op in ("files", "result_read", "finish"):
            rid = input_history.capture_tool(ctx, op, {"ok": True, "op": op})
            self.assertIsNotNone(rid)
        self.assertEqual(input_history.list_page(self.project, "worker")["total"], 3)
        # Bridge error outputs are captured without raw arguments or paths.
        calls = []
        from mizu.runtime import Context
        original = Context._DISPATCH["exec"]
        def failing(self_, args):
            calls.append(dict(args))
            from mizu.errors import Denied as _Denied
            raise _Denied("no such file")
        Context._DISPATCH["exec"] = failing
        try:
            with self.assertRaises(Denied):
                ctx.handle("exec", {"script": "echo marker-arg-123"})
        finally:
            Context._DISPATCH["exec"] = original
        listing = ctx.handle("input_history_list", {"limit": 100})
        errors = [r for r in listing["records"] if r["kind"] == "tool"]
        self.assertTrue(errors)
        # The newest tool record holds the bridge error, not the raw arguments.
        newest_error = ctx.handle("input_history_read", {"id": errors[0]["id"]})
        self.assertIn("no such file", newest_error["page"])
        self.assertNotIn("marker-arg-123", newest_error["page"])
        for row in listing["records"]:
            body = ctx.handle("input_history_read", {"id": row["id"]})["page"]
            self.assertNotIn("marker-arg-123", body)

    def test_large_record_pages_verify_only_exact_stored_bytes(self):
        body = "é🌍\n\"\\" * 3000
        record_id = input_history.append(self.project, "worker", "tool", body,
                                         {"operation": "files"}, operation="files")
        self.assertIsNotNone(record_id)
        parts = []
        offset = 0
        while True:
            page = input_history.read_page(self.project, "worker", record_id,
                                           offset=offset, limit=4096)
            parts.append(page["page"])
            if page["next_offset"] is None:
                self.assertEqual(page["digest"], digest(body.encode("utf-8")))
                break
            self.assertGreater(page["next_offset"], offset)
            offset = page["next_offset"]
        self.assertEqual("".join(parts), body)

        # Same-length body corruption is detected in the block being read.
        path = self.project.root / "sessions" / "worker" / "input-history" / "index.sqlite"
        with contextlib.closing(sqlite3.connect(str(path))) as db:
            body_digest = db.execute("SELECT digest FROM records WHERE id = ?", (record_id,)).fetchone()[0]
            db.execute("UPDATE bodies SET body = ? WHERE digest = ?",
                       (b"x" * len(body.encode()), body_digest))
            db.commit()
        with self.assertRaises(Denied):
            input_history.read_page(self.project, "worker", record_id, offset=0, limit=16)

    def test_exact_bytes_survive_json_expansion_without_silent_skip(self):
        # Bodies that expand under JSON escaping must round-trip exactly and
        # must not be silently skipped.
        tricky = '"\\\n\u0000\u001f' + "é🌍" * 200 + '"' * 500 + "\\" * 500
        rid = input_history.append(self.project, "worker", "tool", tricky,
                                   {"operation": "files"}, operation="files")
        self.assertIsNotNone(rid)
        recalled = input_history.read_page(self.project, "worker", rid, limit=8192)
        # First page plus continuation reconstructs the exact UTF-8 bytes.
        parts = [recalled["page"]]
        offset = recalled["next_offset"]
        while offset is not None:
            nxt = input_history.read_page(self.project, "worker", rid, offset=offset, limit=8192)
            parts.append(nxt["page"])
            offset = nxt["next_offset"]
        self.assertEqual("".join(parts), tricky)
        self.assertEqual(recalled["digest"], digest(tricky.encode("utf-8")))
        self.assertEqual(recalled["total_bytes"], len(tricky.encode("utf-8")))
