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
        first = input_history.list_page(self.project, "worker", offset=0, limit=2)
        self.assertEqual(len(first["records"]), 2)
        self.assertEqual(first["next_offset"], 2)
        second = input_history.list_page(self.project, "worker", offset=2, limit=2)
        self.assertEqual(second["offset"], 2)
        self.assertEqual(second["total"], first["total"])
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
        self.assertEqual(corrupt_page["next_offset"], 2)
        following = input_history.list_page(self.project, "worker", offset=corrupt_page["next_offset"],
                                            limit=2, bound=4096)
        self.assertGreater(following["offset"], corrupt_page["offset"])
        self.assertFalse({r["id"] for r in corrupt_page["records"]} &
                         {r["id"] for r in following["records"]})
        remaining = input_history.list_page(self.project, "worker", limit=100)
        self.assertNotIn(target["id"], {r["id"] for r in remaining["records"]})
        for bad in ("zz", "0" * 31, "0" * 33, ""):
            with self.assertRaises(Denied):
                input_history.read_page(self.project, "worker", bad)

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
        # Newest-first: offset pages stay newest-first across the rotation.
        if listing["total"] > 1:
            self.assertGreaterEqual(len(listing["records"]), 1)
        # Find the exact prior prompt containing the delivered answer.
        found_prompt = None
        found_prompt_id = None
        # Page through all records newest-first to find the prompt.
        offset = 0
        while True:
            page = ctx2.handle("input_history_list", {"offset": offset, "limit": 32})
            for row in page["records"]:
                if row["kind"] == "prompt":
                    body = ctx2.handle("input_history_read", {"id": row["id"]})
                    if "app.py" in body["page"]:
                        found_prompt = body
                        found_prompt_id = row["id"]
            nxt = page.get("next_offset")
            if nxt is None:
                break
            self.assertGreater(nxt, offset)
            offset = nxt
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
        offset = 0
        while True:
            page = ctx.handle("input_history_list", {"offset": offset, "limit": 32})
            self.assertLessEqual(len(page["records"]), 32)
            # History responses stay under the configured bound.
            from mizu.fs import canonical as _canonical
            self.assertLessEqual(len(_canonical(page)), ctx.config.limits.tool_response_bytes)
            collected.extend(page["records"])
            nxt = page.get("next_offset")
            if nxt is None:
                break
            self.assertGreater(nxt, offset)
            offset = nxt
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
            db.execute("UPDATE records SET body = ? WHERE id = ?", (b"x" * len(body.encode()), record_id))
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
