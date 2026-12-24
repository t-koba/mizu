"""Targeted recall by stable id: previews, current address, rotation survival.

Fake-driver scope: drives Context.handle, shared capture helpers and the
role-history store directly (no provider inference, no OCI). Rotation uses the
real forced session rotation; compaction is simulated by intervening summary
records. SQLite incremental-blob tracing proves previews and body pages read only the needed blocks.
"""
import contextlib
import dataclasses
import json
import re
import sqlite3
from unittest.mock import patch

from support import Fixture
from mizu import dispatch_evidence, input_history
from mizu.errors import Denied
from mizu.fs import canonical, digest


def with_history(role):
    caps = tuple(dict.fromkeys((*role.capabilities, "input_history")))
    return dataclasses.replace(role, capabilities=caps)


def corrupt_block(db, record_id, block, block_digest):
    row = db.execute("SELECT digest FROM records WHERE id = ?", (record_id,)).fetchone()
    if row is None:
        raise AssertionError("input-history record is missing")
    changed = db.execute(
        "UPDATE body_blocks SET block_digest = ? WHERE digest = ? AND block = ?",
        (block_digest, row[0], block),
    )
    if changed.rowcount != 1:
        raise AssertionError("input-history integrity block is missing")


class InputHistoryPreviewTests(Fixture):
    def ctx(self, name="worker", history=True):
        ctx = self.context(name)
        if history:
            ctx.role = with_history(ctx.role)
        return ctx

    def test_current_prompt_id_links_exact_dispatch_capture(self):
        ctx = self.ctx()
        self.assertIsNone(getattr(ctx, "_input_history_prompt_id", None))
        # First listing without any dispatch carries no address but is usable.
        empty = ctx.handle("input_history_list", {})
        self.assertNotIn("current_prompt_id", empty)
        self.assertEqual(empty["records"], [])

        class Driver:
            def execute(self, context, prompt, **kwargs):
                return {"ok": True}

        prompt = '{"unit": "current-address-target", "n": 7}'
        original_capture = input_history.capture_prompt
        captured = []
        def capture(*args, **kwargs):
            result = original_capture(*args, **kwargs)
            captured.append(result)
            return result
        with patch.object(input_history, "capture_prompt", side_effect=capture):
            dispatch_evidence.execute(ctx, Driver(), prompt)
        pid = getattr(ctx, "_input_history_prompt_id", None)
        self.assertEqual(captured, [pid])
        self.assertIsNotNone(pid)
        self.assertRegex(pid, r"^[0-9a-f]{32}$")
        # The stored prompt body is byte-exact.
        recalled = ctx.handle("input_history_read", {"id": pid})
        self.assertEqual(recalled["page"], prompt)

        # Model-facing list exposes the exact current address under the grant.
        listing = ctx.handle("input_history_list", {})
        self.assertIn("current_prompt_id", listing)
        self.assertEqual(listing["current_prompt_id"], pid)
        # Same-role authorization: the address resolves.
        via_current = ctx.handle("input_history_read", {"id": listing["current_prompt_id"]})
        self.assertEqual(via_current["page"], prompt)
        # Response stays under the configured bound.
        self.assertLessEqual(len(canonical(listing)), ctx.config.limits.tool_response_bytes)
        self.assertTrue(listing["historical"])
        # Row ids also carry previews even when the address is present.
        self.assertTrue(all("preview" in r and "preview_truncated" in r for r in listing["records"]))

        # A skipped capture clears the address without removing older records.
        ctx._input_history_prompt_id = pid
        with patch.object(input_history, "capture_prompt", return_value=None):
            dispatch_evidence.execute(ctx, Driver(), prompt)
        self.assertIsNone(getattr(ctx, "_input_history_prompt_id", None))
        still_listed = ctx.handle("input_history_list", {})
        self.assertIn(pid, {row["id"] for row in still_listed["records"]})

    def test_previews_are_byte_bounded_utf8_with_truncation(self):
        ctx = self.ctx()
        # Small body: full preview, not truncated.
        small = '{"small": "exact body"}'
        sid = input_history.append(self.project, "worker", "tool", small,
                                   {"operation": "files"}, operation="files")
        # Large body: forces truncation (well above 256 bytes).
        large = "LARGE-MARKER-" + "x" * 2000
        lid = input_history.append(self.project, "worker", "tool", large,
                                   {"operation": "files"}, operation="files")
        # Multibyte split at the 256-byte edge: 255 ASCII + 4-byte emoji + tail.
        split_body = "a" * 255 + "\U0001F600" + "b" * 200
        self.assertEqual(len(("a" * 255).encode("utf-8")), 255)
        mid = input_history.append(self.project, "worker", "tool", split_body,
                                   {"operation": "files"}, operation="files")
        page = input_history.list_page(self.project, "worker", limit=10)
        by_id = {r["id"]: r for r in page["records"]}
        for rid in (sid, lid, mid):
            self.assertIn(rid, by_id)
        srow, lrow, mrow = by_id[sid], by_id[lid], by_id[mid]
        # Small preview is exact.
        self.assertEqual(srow["preview"], small)
        self.assertFalse(srow["preview_truncated"])
        # Large preview is bounded, valid UTF-8, flagged truncated.
        self.assertTrue(lrow["preview_truncated"])
        self.assertLessEqual(len(lrow["preview"].encode("utf-8")), input_history.PREVIEW_BYTES)
        self.assertEqual(lrow["preview"], large[:len(lrow["preview"])])
        self.assertTrue(large.startswith(lrow["preview"]))
        # Split character is trimmed, never half-decoded.
        self.assertTrue(mrow["preview_truncated"])
        self.assertLessEqual(len(mrow["preview"].encode("utf-8")), input_history.PREVIEW_BYTES)
        mrow["preview"].encode("utf-8").decode("utf-8")
        self.assertEqual(mrow["preview"], "a" * 255)
        # Every preview fits the fixed bound and the page fits the tool bound.
        for row in page["records"]:
            self.assertLessEqual(len(row["preview"].encode("utf-8")), input_history.PREVIEW_BYTES)
            self.assertIsInstance(row["preview_truncated"], bool)
            self.assertIn("id", row)
        self.assertLessEqual(len(canonical(page)), ctx.config.limits.tool_response_bytes)
        # Previews identify without opening bodies: large marker visible.
        self.assertIn("LARGE-MARKER-", lrow["preview"])

    def test_current_address_does_not_break_a_tight_list_bound(self):
        old_id = input_history.append(self.project, "worker", "tool", "old body",
                                      {"operation": "files"}, operation="files")
        new_id = input_history.append(self.project, "worker", "tool", "new body",
                                      {"operation": "files"}, operation="files")
        baseline = input_history.list_page(self.project, "worker", limit=1)
        bound = len(canonical(baseline))
        bounded = input_history.list_page(self.project, "worker", limit=1, bound=bound,
                                          current_prompt_id=new_id)
        self.assertEqual([row["id"] for row in bounded["records"]], [new_id])
        self.assertNotIn("current_prompt_id", bounded)
        self.assertLessEqual(len(canonical(bounded)), bound)
        following = input_history.list_page(self.project, "worker", limit=1, bound=bound,
                                            cursor=bounded["next_cursor"])
        self.assertEqual([row["id"] for row in following["records"]], [old_id])

    def test_older_record_found_by_id_after_rotations_without_full_reads(self):
        from mizu.engine_config import effective, rotate_session, session_record
        ctx1 = self.ctx()
        target_prompt = '{"unit": "old-target-after-compaction", "marker": "TARGET-OLD-9f3a"}'
        tid = input_history.capture_prompt(ctx1, target_prompt, provenance={"prompt_mode": "full"})
        self.assertIsNotNone(tid)
        # Intervening large records (each spans two integrity blocks).
        intervening = []
        for i in range(6):
            body = ("FILLER-%d-" % i) + "y" * 5000
            rid = input_history.append(self.project, "worker", "tool", body,
                                       {"operation": "files", "n": i}, operation="files")
            intervening.append(rid)
        # Corrupt only the second-block hashes. Preview listings must inspect
        # only their first integrity block and must not validate full bodies.
        db_path = self.project.root / "sessions" / "worker" / "input-history" / "index.sqlite"
        with contextlib.closing(sqlite3.connect(str(db_path))) as db:
            for rid in intervening:
                corrupt_block(db, rid, 1, "0" * 64)
            db.commit()
        # Repeated session rotations with intervening compacted-summary rows:
        # history remains in role state rather than the replaced session file.
        for n in range(3):
            settings = effective(ctx1.config, ctx1.role, ctx1.role.profile)
            path, _ = session_record(ctx1, ctx1.role.profile, settings)
            record = rotate_session(path, ctx1.run_dir, "test forced rotation %d" % n)
            self.assertTrue(record["rotated"])
            input_history.append(self.project, "worker", "context",
                                 "COMPACTED-SUMMARY-%d " % n + "z" * 600,
                                 {"part": "compacted_summary"})
        ctx2 = self.ctx()
        # Page through previews only; find the older record by preview/id.
        found_id = None
        cursor = None
        pages = 0
        queries = []
        blob_reads = []
        real_connect = input_history.sqlite3.connect
        class TracedBlob:
            def __init__(self, blob, rowid):
                self.blob = blob
                self.rowid = rowid
            def read(self, size=-1):
                blob_reads.append((self.rowid, size))
                return self.blob.read(size)
            def __len__(self):
                return len(self.blob)
            def seek(self, offset, origin=0):
                return self.blob.seek(offset, origin)
            def __enter__(self):
                return self
            def __exit__(self, *_):
                self.blob.close()
        class TracingConnection(sqlite3.Connection):
            def blobopen(self, table, column, rowid, /, *, readonly=False, name="main"):
                blob = super().blobopen(table, column, rowid, readonly=readonly, name=name)
                return TracedBlob(blob, rowid)
        def traced_connect(*args, **kwargs):
            kwargs["factory"] = TracingConnection
            db = real_connect(*args, **kwargs)
            db.set_trace_callback(queries.append)
            return db
        with patch.object(input_history.sqlite3, "connect", side_effect=traced_connect):
            while True:
                args = {"limit": 4} if cursor is None else {"cursor": cursor, "limit": 4}
                page = ctx2.handle("input_history_list", args)
                pages += 1
                self.assertLessEqual(len(canonical(page)), ctx2.config.limits.tool_response_bytes)
                for row in page["records"]:
                    # Previews alone identify the target; no body reads here.
                    if "TARGET-OLD-9f3a" in row.get("preview", ""):
                        found_id = row["id"]
                    # Intervening previews still project despite second-block damage.
                    if row["id"] in intervening:
                        self.assertIn("FILLER-", row["preview"])
                nxt = page.get("next_cursor")
                if nxt is None:
                    break
                cursor = nxt
                if pages > 20:
                    self.fail("paging did not terminate")
        self.assertFalse(any(re.search(r"\bbody\b", query, re.IGNORECASE) for query in queries))
        self.assertTrue(blob_reads)
        self.assertTrue(all(0 < size <= input_history.BLOCK_BYTES for _, size in blob_reads))
        self.assertIn(input_history.BLOCK_BYTES, [size for _, size in blob_reads])
        self.assertIsNotNone(found_id)
        self.assertEqual(found_id, tid)
        # Targeted read by stable id returns the exact older body.
        body = ctx2.handle("input_history_read", {"id": found_id})
        self.assertEqual(body["page"], target_prompt)
        self.assertEqual(body["digest"], digest(target_prompt.encode("utf-8")))
        # Deep reads of corrupted intervening rows fail closed (second block).
        bad = intervening[0]
        with self.assertRaises(Denied):
            # Offset into the second block touches the corrupted digest.
            input_history.read_page(self.project, "worker", bad, offset=4096, limit=100)
        # First-block reads of the same row still work (preview path).
        first = input_history.read_page(self.project, "worker", bad, offset=0, limit=100)
        self.assertTrue(first["page"])

    def test_large_body_page_reads_only_touched_integrity_blocks(self):
        body = "PAGE-TARGET-" + "x" * (1024 * 1024)
        rid = input_history.append(self.project, "worker", "tool", body,
                                   {"operation": "files"}, operation="files")
        reads = []
        real_connect = input_history.sqlite3.connect

        class TracedBlob:
            def __init__(self, blob, rowid):
                self.blob = blob
                self.rowid = rowid
            def read(self, size=-1):
                reads.append((self.rowid, size))
                return self.blob.read(size)
            def __len__(self):
                return len(self.blob)
            def seek(self, offset, origin=0):
                return self.blob.seek(offset, origin)
            def __enter__(self):
                return self
            def __exit__(self, *_):
                self.blob.close()

        class TracingConnection(sqlite3.Connection):
            def blobopen(self, table, column, rowid, /, *, readonly=False, name="main"):
                blob = super().blobopen(table, column, rowid, readonly=readonly, name=name)
                return TracedBlob(blob, rowid)

        def traced_connect(*args, **kwargs):
            kwargs["factory"] = TracingConnection
            return real_connect(*args, **kwargs)

        offset = 10_000
        with patch.object(input_history.sqlite3, "connect", side_effect=traced_connect):
            page = input_history.read_page(self.project, "worker", rid, offset=offset, limit=128)
        self.assertEqual(page["page"], body[offset:offset + 128])
        self.assertEqual(page["total_bytes"], len(body.encode("utf-8")))
        self.assertEqual(len(reads), 1)
        self.assertTrue(0 < reads[0][1] <= input_history.BLOCK_BYTES)

    def test_corrupt_first_block_skips_in_listing_and_role_isolation(self):
        ctx = self.ctx()
        good = input_history.append(self.project, "worker", "tool", canonical({"g": 1}).decode(),
                                    {"operation": "files"}, operation="files")
        victim = input_history.append(self.project, "worker", "tool", canonical({"v": 2}).decode(),
                                      {"operation": "files"}, operation="files")
        db_path = self.project.root / "sessions" / "worker" / "input-history" / "index.sqlite"
        with contextlib.closing(sqlite3.connect(str(db_path))) as db:
            corrupt_block(db, victim, 0, "f" * 64)
            db.commit()
        page = ctx.handle("input_history_list", {"limit": 10})
        ids = {r["id"] for r in page["records"]}
        self.assertIn(good, ids)
        self.assertNotIn(victim, ids)
        # Corrupt first block fails closed on direct read.
        with self.assertRaises(Denied):
            ctx.handle("input_history_read", {"id": victim})
        # Same-role good read still works.
        recalled = ctx.handle("input_history_read", {"id": good})
        self.assertEqual(json.loads(recalled["page"]), {"g": 1})
        # Cross-role: no listing, no read by id, no current address leak.
        reviewer = self.context("reviewer")
        reviewer.role = with_history(reviewer.role)
        isolated = reviewer.handle("input_history_list", {})
        self.assertEqual(isolated["records"], [])
        self.assertNotIn("current_prompt_id", isolated)
        with self.assertRaises(Denied):
            reviewer.handle("input_history_read", {"id": good})
        # Row ids work even when current_prompt_id is absent.
        fresh = self.ctx()
        fresh._input_history_prompt_id = None
        plist = fresh.handle("input_history_list", {"limit": 10})
        self.assertNotIn("current_prompt_id", plist)
        by_id = ctx.handle("input_history_read", {"id": good})
        self.assertEqual(json.loads(by_id["page"]), {"g": 1})
