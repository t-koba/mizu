"""Model-facing queue tools: grants, actor binding, validation and dispatch."""
import dataclasses
import unittest
from unittest.mock import patch

import support  # noqa: F401
from support import Fixture
from mizu.errors import Busy, Denied
from mizu.fs import atomic_write, canonical, read_json
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import MAX_ROWS
from mizu.kernel.queues import MAX_RETENTION_SCAN
from mizu.project import Project
from mizu.protocol import DEFINITIONS, operation_allowed, tool_definitions, validate
from mizu.runtime import OBSERVATIONAL_OPS

QUEUES = {
    "notes": {
        "write": ["role:worker", "operator"],
        "read": ["role:worker", "role:searcher"],
        "remove": ["role:worker"],
        "wake": ["role:worker"],
        "schema": {"title": {"type": "string", "max": 80, "required": True},
                   "seq": {"type": "integer"}},
    },
    "retained": {
        "write": ["operator"], "read": ["role:worker"],
        "remove": ["role:worker"], "retain_last": 3,
    },
    "sealed": {
        "write": ["operator"],
        "read": ["role:searcher"],
    },
}


class QueueTools(Fixture):
    def setUp(self):
        super().setUp()
        roles = {}
        for name, role in self.config.roles.items():
            capabilities = tuple(role.capabilities)
            if name in ("worker", "searcher"):
                capabilities += ("queues",)
            roles[name] = dataclasses.replace(role, capabilities=capabilities)
        self.config = dataclasses.replace(self.config, roles=roles,
                                          queues=parse_queues(QUEUES))
        self.project = Project(self.config, self.project.name)

    def granted(self, name="worker"):
        return self.context(name)

    def delivery_unit(self, queue, seq, actor="role:worker"):
        path = (self.project.root / "queues" / queue / "delivery" / f"{seq:020d}"
                / (actor.replace(":", "_") + ".json"))
        return read_json(path)["unit"]

    def test_end_to_end_actor_binding_and_bounded_pages(self):
        ctx = self.granted()
        first = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "one"}})
        self.assertEqual(first["author"], "role:worker")
        self.assertEqual(first["seq"], 1)
        retry = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "one"},
                                           "id": first["id"]})
        self.assertEqual(retry, first)
        with self.assertRaisesRegex(Denied, "different content"):
            ctx.handle("queue_write", {"queue": "notes", "body": {"title": "two"},
                                       "id": first["id"]})
        store = self.project.kernel_queues
        # The worker's own append is credited to it, so an operator's message
        # is what a read actually delivers.
        second = store.append("notes", {"title": "two"}, "operator")
        third = store.append("notes", {"title": "three"}, "operator")
        fourth = store.append("notes", {"title": "four"}, "operator")
        page = ctx.handle("queue_read", {"queue": "notes", "limit": 1})
        self.assertEqual([item["id"] for item in page["messages"]], [second["id"]])
        self.assertTrue(page["more"])
        self.assertTrue(store.delivered("notes", second["seq"], "role:worker"))
        self.assertEqual(self.delivery_unit("notes", second["seq"]), ctx.run_dir.name)
        rest = ctx.handle("queue_read", {"queue": "notes", "cursor": page["next"], "limit": 1})
        self.assertEqual([item["id"] for item in rest["messages"]], [third["id"]])
        self.assertTrue(store.delivered("notes", third["seq"], "role:worker"))
        self.assertEqual(self.delivery_unit("notes", third["seq"]), ctx.run_dir.name)
        self.assertEqual(ctx.handle("message_read", {"id": fourth["id"]}), fourth)
        self.assertTrue(store.delivered("notes", fourth["seq"], "role:worker"))
        self.assertEqual(self.delivery_unit("notes", fourth["seq"]), ctx.run_dir.name)
        self.assertEqual(ctx.handle("queue_read", {"queue": "notes"})["messages"], [])
        self.assertEqual(ctx.handle("message_read", {"id": first["id"]}), first)
        with self.assertRaises(Denied):
            ctx.handle("message_read", {"id": "0" * 32})

    def test_query_seeks_by_sequence_across_sparse_pages_and_replays(self):
        ctx, store = self.granted(), self.project.kernel_queues
        older = store.append("notes", {"title": "match"}, "operator", now="2026-01-02T00:00:00Z")
        for _ in range(MAX_ROWS):
            store.append("notes", {"title": "skip"}, "operator", now="2026-01-02T00:00:00Z")
        late = store.append("notes", {"title": "match"}, "operator", now="2026-01-01T00:00:00Z")
        self.assertFalse(store._query_key_path("notes").exists())
        query = {"where": {"op": "eq", "field": "body.title", "value": "match"},
                 "select": ["id"], "limit": 1}
        args = {"queue": "notes", "query": query}
        first = ctx.handle("queue_query", args)
        self.assertEqual(first["rows"], [{"id": late["id"]}])
        self.assertTrue(first["pending"])
        self.assertIsNone(first["more"])
        with patch.object(store, "_message", wraps=store._message) as read:
            middle = ctx.handle("queue_query", {**args, "cursor": first["next"]})
            # Query housekeeping runs bounded retention first, which examines
            # the retained prefix once; the page itself still seeks by seq.
            seen = [call.args[1] for call in read.call_args_list]
            expected = list(range(late["seq"] - 1, older["seq"], -1))
            self.assertEqual(seen[-len(expected):], expected)
            self.assertLessEqual(len(seen), len(expected) + 2)
        self.assertEqual(middle["rows"], [])
        self.assertTrue(middle["pending"])
        self.assertEqual(ctx.handle("queue_query", {**args, "cursor": first["next"]}), middle)
        last = ctx.handle("queue_query", {**args, "cursor": middle["next"]})
        self.assertEqual(last["rows"], [{"id": older["id"]}])
        self.assertFalse(last["pending"])
        self.assertIsNone(last["next"])
        self.assertFalse(ctx.progress_tool)
        self.assertFalse(ctx.progress_message)

    def test_query_cursor_rejects_changed_view_and_appended_or_removed_facts(self):
        ctx, store = self.granted(), self.project.kernel_queues
        messages = [store.append("notes", {"title": str(i)}, "operator") for i in range(3)]
        args = {"queue": "notes", "query": {"limit": 1}}
        first = ctx.handle("queue_query", args)
        continuation = {**args, "cursor": first["next"]}
        with self.assertRaisesRegex(Denied, "stale"):
            self.granted("searcher").handle("queue_query", continuation)
        with self.assertRaisesRegex(Denied, "stale"):
            ctx.handle("queue_query", {**continuation, "query": {"limit": 2}})
        changed = dataclasses.replace(store.queues["notes"], fields={})
        with patch.dict(store.queues, notes=changed), self.assertRaisesRegex(Denied, "stale"):
            ctx.handle("queue_query", continuation)
        different = "B" if first["next"][0] == "A" else "A"
        with self.assertRaisesRegex(Denied, "stale"):
            ctx.handle("queue_query", {**args, "cursor": different + first["next"][1:]})
        store.append("notes", {"title": "new"}, "operator")
        with self.assertRaisesRegex(Denied, "stale"):
            ctx.handle("queue_query", continuation)
        first = ctx.handle("queue_query", args)
        ctx.handle("queue_remove", {"id": messages[1]["id"]})
        self.assertFalse(store._query_key_path("notes").exists())
        with self.assertRaisesRegex(Denied, "stale"):
            ctx.handle("queue_query", {**args, "cursor": first["next"]})

    def test_query_checks_capability_acl_and_bounds_before_reading_rows(self):
        ctx, store = self.granted(), self.project.kernel_queues
        with patch.object(store, "_locked") as acquire:
            with self.assertRaisesRegex(Denied, "may not read sealed"):
                ctx.handle("queue_query", {"queue": "sealed"})
            with self.assertRaisesRegex(Denied, "no capability"):
                self.context("consult").handle("queue_query", {"queue": "notes"})
            acquire.assert_not_called()
        with patch.object(store, "_message") as read:
            for query in ({"limit": MAX_ROWS + 1}, {"order": [{"field": "seq", "desc": False}]},
                          {"order": [{"field": "body.title", "desc": True}]},
                          {"where": None}):
                with self.subTest(query=query), patch.object(store, "_locked") as acquire:
                    with self.assertRaises(Denied):
                        ctx.handle("queue_query", {"queue": "notes", "query": query})
                    acquire.assert_not_called()
            count_result = ctx.handle("queue_query", {"queue": "notes",
                                                       "query": {"count": True}})
            self.assertEqual(count_result["count"], 0)
            read.assert_not_called()

    def test_query_withholds_body_at_cursor_time_without_delivering(self):
        ctx, store = self.granted(), self.project.kernel_queues
        before = "2026-01-01T00:00:00+00:00"
        after = "2026-01-02T00:00:00+00:00"
        pending = store.append("notes", {"title": "secret\ntext", "seq": 37}, "operator",
                               now=before, deliver_at=after)
        store.append("notes", {"title": "first"}, "operator", now=before)
        query = {"select": ["seq", "body.seq", "body.title"], "limit": 1}
        args = {"queue": "notes", "query": query}
        with patch("mizu.kernel.queue_query.now", return_value=before):
            first = ctx.handle("queue_query", args)
            withheld = ctx.handle("queue_query", {**args, "cursor": first["next"]})
            self.assertEqual(withheld["rows"], [{"seq": pending["seq"], "body.seq": None,
                                                "body.title": None}])
            where = {"op": "regex", "field": "body.title", "pattern": "^secret"}
            self.assertEqual(ctx.handle("queue_query", {**args, "query": {"where": where}})["rows"], [])
        with patch("mizu.kernel.queue_query.now", return_value=after):
            self.assertEqual(ctx.handle("queue_query", {**args, "cursor": first["next"]}), withheld)
            due = ctx.handle("queue_query", {**args, "query": {**query, "where": where}})
            self.assertEqual(due["rows"], [{"seq": pending["seq"], "body.seq": 37,
                                           "body.title": "secret\ntext"}])
            self.assertEqual(due["view_at"], after)
        self.assertFalse((self.project.root / "queues" / "notes" / "delivery").exists())
        # The query must not recover a writer's intent, which could itself record delivery.
        intent = self.project.root / "queues" / "intent.json"
        atomic_write(intent, canonical({"message": pending}))
        with self.assertRaises(Busy):
            ctx.handle("queue_query", args)
        self.assertTrue(intent.exists())

    def test_query_preserves_replacement_annotations(self):
        ctx, store = self.granted(), self.project.kernel_queues
        old = store.append("notes", {"title": "old"}, "operator")
        args = {"queue": "notes", "query": {"select": ["id", "replaces", "replaced_by", "body.title"]}}
        self.assertEqual(ctx.handle("queue_query", args)["rows"][0]["replaced_by"], None)
        new = store.append("notes", {"title": "new"}, "operator", replaces=old["id"])
        rows = ctx.handle("queue_query", args)["rows"]
        self.assertEqual(rows, [
            {"id": new["id"], "replaces": old["id"], "replaced_by": None, "body.title": "new"},
            {"id": old["id"], "replaces": None, "replaced_by": new["id"], "body.title": "old"},
        ])

    def test_query_obeys_retained_boundary_and_only_recorded_tombstones(self):
        ctx, store = self.granted(), self.project.kernel_queues
        history = [store.append("retained", {}, "operator") for _ in range(5)]
        removed = ctx.handle("queue_remove", {"id": history[3]["id"]})
        args = {"queue": "retained", "query": {"select": ["seq"]}}
        self.assertEqual(ctx.handle("queue_query", args)["rows"], [{"seq": n} for n in (5, 4, 3)])
        null_author = {"op": "eq", "field": "author", "value": None}
        rows = ctx.handle("queue_query", {**args, "query": {"where": null_author}})["rows"]
        self.assertEqual(rows, [{"seq": 4, "queue": "retained", "id": history[3]["id"],
                                 "removed": True, "removed_by": "role:worker",
                                 "removed_at": removed["removed"]["at"], "author": None,
                                 "at": None, "deliver_at": None, "replaces": None, "replaced_by": None}])
        path = self.project.root / "queues" / "retained" / "messages" / f"{3:020d}.json"
        path.unlink()
        with self.assertRaisesRegex(Denied, "sequence gap at 3"):
            ctx.handle("queue_query", args)

    def test_query_rejects_corrupt_removal_fact_inside_scanned_window(self):
        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00Z"
        young_at = "2026-01-02T00:00:00Z"
        messages = [store.append("notes", {"title": str(i)}, "operator", now=old_at)
                    for i in range(3)]
        with patch("mizu.kernel.queues.clock", return_value=young_at):
            ctx.handle("queue_read", {"queue": "notes"})
            self.granted("searcher").handle("queue_read", {"queue": "notes"})
            ctx.handle("queue_remove", {"id": messages[1]["id"]})
        # A scanned high-water proves retention gaps, not malformed explicit
        # removal records; retention must stop before crossing the corruption.
        store._write_retention("notes", 0, 3)
        removed = (self.project.root / "queues" / "notes" / "removed"
                   / f"{messages[1]['seq']:020d}.json")
        atomic_write(removed, canonical({"broken": True}))
        query_at = "2026-03-05T00:00:00Z"
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                with self.assertRaisesRegex(Denied, "Corrupt queue removal fact"):
                    ctx.handle("queue_query", {"queue": "notes", "query": {"select": ["seq"]}})
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertEqual((prefix, scanned), (1, 3))
        self.assertIsNotNone(store._message("notes", messages[2]["seq"]))

    def test_query_cursor_stales_when_a_delivery_read_advances_retention(self):
        ctx, store = self.granted(), self.project.kernel_queues
        for title in ("old", "new"):
            store.append("notes", {"title": title}, "operator", now="2026-01-01T00:00:00Z")
        # Ack both readers while the rows are still young; only the later read
        # changes retention, with no append in between the two query pages.
        with patch("mizu.kernel.queues.clock", return_value="2026-01-02T00:00:00Z"):
            ctx.handle("queue_read", {"queue": "notes"})
            self.granted("searcher").handle("queue_read", {"queue": "notes"})
        args = {"queue": "notes", "query": {"limit": 1}}
        with patch("mizu.kernel.queue_query.now", return_value="2026-01-02T00:00:00Z"):
            with patch("mizu.kernel.queues.clock", return_value="2026-01-02T00:00:00Z"):
                first = ctx.handle("queue_query", args)
        with patch("mizu.kernel.queues.clock", return_value="2026-03-01T00:00:00Z"):
            ctx.handle("queue_read", {"queue": "notes"})
        with self.assertRaisesRegex(Denied, "stale"):
            ctx.handle("queue_query", {**args, "cursor": first["next"]})
        self.assertEqual(ctx.handle("queue_query", args)["rows"], [])

    def test_query_cursor_stales_when_retention_scan_advances_without_removal(self):
        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        recent_at = "2026-01-02T00:00:00+00:00"
        old = store.append("notes", {"title": "old"}, "operator", now=old_at)
        # Deliver the old row while young so later retention can examine it;
        # its reference, not an undelivered reader, will hold the prefix.
        with patch("mizu.kernel.queues.clock", return_value=recent_at):
            ctx.handle("queue_read", {"queue": "notes"})
            self.granted("searcher").handle("queue_read", {"queue": "notes"})
        referrer = store.append("notes", {"title": "ref"}, "role:worker",
                                now=recent_at, refs=[old["id"]])
        args = {"queue": "notes", "query": {"limit": 1}}
        # The first view is young: no retention scan has processed seq1.
        with patch("mizu.kernel.queue_query.now", return_value=recent_at):
            with patch("mizu.kernel.queues.clock", return_value=recent_at):
                first = ctx.handle("queue_query", args)
        self.assertEqual([row["seq"] for row in first["rows"]], [referrer["seq"]])
        self.assertTrue(first["pending"])
        self.assertEqual(store._retention_bounds("notes")[:2], (0, 0))
        # Later housekeeping examines the now-expired referenced seq1, but
        # removes nothing and leaves the retained prefix and head unchanged.
        # The scanned high-water is part of the cursor revision nevertheless.
        continuation = {**args, "cursor": first["next"]}
        with patch("mizu.kernel.queue_query.now", return_value="2026-03-05T00:00:00+00:00"):
            with patch("mizu.kernel.queues.clock", return_value="2026-03-05T00:00:00+00:00"):
                with self.assertRaisesRegex(Denied, "stale"):
                    ctx.handle("queue_query", continuation)
        self.assertEqual(store._retained("notes"), 0)
        self.assertEqual(store._retention_bounds("notes")[1], old["seq"])

    def test_query_skips_referenced_prefix_retention_holes_and_invalidates(self):
        """Retention holes behind a pinned seq are skipped, not corruption.

        A 1-day queue pins seq1 via a fresh referrer while expired seq2/3 are
        correctly removed. Query skips the holes proven by the bounded
        scanned high-water, records no delivery or wake, invalidates the old
        continuation once the prefix advances, and still fails closed on a
        truly unexplained gap. No per-message proof files are created and
        retention state stays bounded by one small file.
        """
        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        fresh_at = "2026-03-05T00:00:00+00:00"
        first = store.append("notes", {"title": "pinned"}, "operator", now=old_at)
        second = store.append("notes", {"title": "old2"}, "operator", now=old_at)
        third = store.append("notes", {"title": "old3"}, "operator", now=old_at)
        referrer = store.append("notes", {"title": "referrer"}, "role:worker",
                                now=fresh_at, refs=[first["id"]])
        # Deliver everything while young enough that only the later
        # housekeeping expires the unreferenced prefix.
        with patch("mizu.kernel.queues.clock", return_value="2026-01-02T00:00:00Z"):
            ctx.handle("queue_read", {"queue": "notes"})
            self.granted("searcher").handle("queue_read", {"queue": "notes"})
        fresh = store.append("notes", {"title": "fresh"}, "operator", now=fresh_at)
        args = {"queue": "notes", "query": {"select": ["seq"], "limit": 10}}
        with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
            with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                page = ctx.handle("queue_query", args)
        # Descending: fresh, referrer, pinned; holes 3 and 2 are skipped via
        # scanned high-water, counted as candidates but never matching.
        self.assertEqual([row["seq"] for row in page["rows"]],
                         [fresh["seq"], referrer["seq"], first["seq"]])
        self.assertFalse(page["pending"])
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertEqual(prefix, 0)
        self.assertGreaterEqual(scanned, third["seq"])
        # No per-message proof state: the bounded progress file explains holes.
        pruned_dir = self.project.root / "queues" / "notes" / "pruned"
        if pruned_dir.exists():
            self.assertEqual(list(pruned_dir.glob("*.json")), [])
        retain_path = self.project.root / "queues" / "notes" / "retain.json"
        self.assertLessEqual(retain_path.stat().st_size, 128)
        retained = read_json(retain_path)
        self.assertEqual(set(retained), {"seq", "scanned"})
        # Query records no delivery or wake for the rows it returns.
        self.assertFalse(store.delivered("notes", fresh["seq"], "role:worker"))
        limited = {"queue": "notes", "query": {"limit": 1}}
        with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
            with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                head_page = ctx.handle("queue_query", limited)
        self.assertEqual([row["seq"] for row in head_page["rows"]], [fresh["seq"]])
        continuation = {**limited, "cursor": head_page["next"]}
        # Removing the referrer unpins seq1; the next housekeeping advances
        # the prefix past the holes.
        ctx.handle("queue_remove", {"id": referrer["id"]})
        with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
            with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                advanced = ctx.handle("queue_query", args)
        self.assertEqual([row["seq"] for row in advanced["rows"]], [fresh["seq"]])
        retained = store._retained("notes")
        self.assertGreaterEqual(retained, referrer["seq"])
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertGreaterEqual(prefix, referrer["seq"])
        self.assertGreaterEqual(scanned, prefix)
        if pruned_dir.exists():
            self.assertEqual(list(pruned_dir.glob("*.json")), [])
        with self.assertRaisesRegex(Denied, "stale"):
            with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
                with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                    ctx.handle("queue_query", continuation)
        # A hole without retention progress or a removal tombstone still fails closed.
        victim = self.project.root / "queues" / "notes" / "messages" / f"{fresh['seq']:020d}.json"
        victim.unlink()
        with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
            with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                with self.assertRaisesRegex(Denied, "sequence gap"):
                    ctx.handle("queue_query", args)

    def test_query_migrates_legacy_retention_holes_within_one_window(self):
        """The old retain.json format had no proof for valid interior holes."""
        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        fresh_at = "2026-03-05T00:00:00+00:00"
        first = store.append("notes", {"title": "pinned"}, "operator", now=old_at)
        second = store.append("notes", {"title": "old2"}, "operator", now=old_at)
        third = store.append("notes", {"title": "old3"}, "operator", now=old_at)
        with patch("mizu.kernel.queues.clock", return_value="2026-01-02T00:00:00Z"):
            ctx.handle("queue_read", {"queue": "notes"})
            self.granted("searcher").handle("queue_read", {"queue": "notes"})
        referrer = store.append("notes", {"title": "ref"}, "role:worker",
                                now=fresh_at, refs=[first["id"]])
        # Model an on-disk queue written by the previous retention format:
        # it has the valid holes but only the old contiguous-prefix marker.
        retain_path = self.project.root / "queues" / "notes" / "retain.json"
        atomic_write(retain_path, canonical({"seq": 0}))
        args = {"queue": "notes", "query": {"select": ["seq"], "limit": 10}}
        with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
            with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                page = ctx.handle("queue_query", args)
        self.assertEqual([row["seq"] for row in page["rows"]],
                         [referrer["seq"], first["seq"]])
        self.assertFalse(page["pending"])
        prefix, scanned, legacy, _sweep = store._retention_bounds("notes")
        self.assertEqual(prefix, 0)
        self.assertGreaterEqual(scanned, third["seq"])
        self.assertFalse(legacy)
        for message in (second, third):
            self.assertIsNone(store._message("notes", message["seq"]))

    def test_query_absent_retention_state_does_not_trust_sequence_gap(self):
        ctx, store = self.granted(), self.project.kernel_queues
        stamp = "2026-03-05T00:00:00Z"
        first = store.append("notes", {"title": "first"}, "operator", now=stamp)
        missing = store.append("notes", {"title": "missing"}, "operator", now=stamp)
        store.append("notes", {"title": "last"}, "operator", now=stamp)
        path = (self.project.root / "queues" / "notes" / "messages"
                / f"{missing['seq']:020d}.json")
        path.unlink()
        self.assertFalse((self.project.root / "queues" / "notes" / "retain.json").exists())
        with patch("mizu.kernel.queue_query.now", return_value=stamp):
            with patch("mizu.kernel.queues.clock", return_value=stamp):
                with self.assertRaisesRegex(Denied, f"sequence gap at {missing['seq']}"):
                    ctx.handle("queue_query", {"queue": "notes", "query": {"select": ["seq"]}})
        self.assertIsNotNone(store._message("notes", first["seq"]))

    def test_query_unexplained_gap_holds_retention_progress(self):
        """An unexplained gap fails closed and holds retention progress."""
        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        fresh_at = "2026-03-05T00:00:00+00:00"
        keep = store.append("notes", {"title": "keep"}, "operator", now=old_at)
        middle = store.append("notes", {"title": "middle"}, "operator", now=old_at)
        later = store.append("notes", {"title": "later"}, "operator", now=old_at)
        gap_seq = middle["seq"]
        # Deliver while young so later housekeeping would expire the rows.
        with patch("mizu.kernel.queues.clock", return_value="2026-01-02T00:00:00Z"):
            ctx.handle("queue_read", {"queue": "notes"})
            self.granted("searcher").handle("queue_read", {"queue": "notes"})
        # Establish new-format progress first; the following gap was not
        # covered by the high-water and must still fail closed.
        store._write_retention("notes", 0, gap_seq - 1)
        victim = (self.project.root / "queues" / "notes" / "messages"
                  / f"{gap_seq:020d}.json")
        victim.unlink()
        args = {"queue": "notes", "query": {"select": ["seq"]}}
        with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
            with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                with self.assertRaisesRegex(Denied, "sequence gap"):
                    ctx.handle("queue_query", args)
        # Retention held both prefix and scanned at the gap: the later live
        # row is not deleted beyond corruption and no proof is manufactured.
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertLessEqual(scanned, gap_seq - 1)
        self.assertLessEqual(prefix, gap_seq - 1)
        self.assertTrue((self.project.root / "queues" / "notes" / "messages"
                         / f"{later['seq']:020d}.json").exists())
        pruned_dir = self.project.root / "queues" / "notes" / "pruned"
        if pruned_dir.exists():
            self.assertEqual(list(pruned_dir.glob("*.json")), [])

    def test_retention_crash_ordering_keeps_hole_explained_and_live_revisited(self):
        """A crash during deletion never loses a valid hole or a live body."""
        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        fresh_at = "2026-03-05T00:00:00+00:00"
        # Append before any delivery so append-time retention cannot delete:
        # undelivered rows hold the prefix. Deliver young, then let the crash
        # simulation control the first fresh housekeeping instant.
        with patch("mizu.kernel.queues.clock", return_value="2026-01-02T00:00:00Z"):
            first = store.append("notes", {"title": "pinned"}, "operator", now=old_at)
            second = store.append("notes", {"title": "old2"}, "operator", now=old_at)
            third = store.append("notes", {"title": "old3"}, "operator", now=old_at)
            referrer = store.append("notes", {"title": "referrer"}, "role:worker",
                                    now=fresh_at, refs=[first["id"]])
            fresh = store.append("notes", {"title": "fresh"}, "operator", now=fresh_at)
            ctx.handle("queue_read", {"queue": "notes"})
            self.granted("searcher").handle("queue_read", {"queue": "notes"})
        args = {"queue": "notes", "query": {"select": ["seq"], "limit": 10}}
        # Crash after scanned write-ahead but before any unlink: live stays.
        real_remove = store._remove_message
        def crash_before_unlink(queue, seq, message):
            raise RuntimeError("crash before unlink")
        with patch("mizu.kernel.queues.clock", return_value=fresh_at):
            with patch.object(store, "_remove_message", side_effect=crash_before_unlink):
                try:
                    import datetime as _dt
                    store._retain("notes", store.queues["notes"],
                                 _dt.datetime.fromisoformat(fresh_at))
                except RuntimeError:
                    pass
        # Live expired rows are still present and revisitable; scanned already
        # covers the examined window so a later crash-after-unlink stays proven.
        self.assertTrue((self.project.root / "queues" / "notes" / "messages"
                         / f"{second['seq']:020d}.json").exists())
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertGreaterEqual(scanned, third["seq"])
        # Crash after unlink but before prefix advance: holes stay explained.
        seen_unlinks: list[int] = []
        def crash_after_first_unlink(queue, seq, message):
            real_remove(queue, seq, message)
            seen_unlinks.append(seq)
            if len(seen_unlinks) == 1:
                raise RuntimeError("crash after unlink before prefix")
        with patch("mizu.kernel.queues.clock", return_value=fresh_at):
            with patch.object(store, "_remove_message", side_effect=crash_after_first_unlink):
                try:
                    store._retain("notes", store.queues["notes"],
                                 __import__("datetime").datetime.fromisoformat(fresh_at))
                except RuntimeError:
                    pass
        self.assertTrue(seen_unlinks)
        # The interrupted hole is still explained by scanned high-water, and
        # the remaining live expired row is still revisitable (not skipped).
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertGreaterEqual(scanned, third["seq"])
        with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
            with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                page = ctx.handle("queue_query", args)
        seqs = [row["seq"] for row in page["rows"]]
        self.assertIn(first["seq"], seqs)
        self.assertIn(fresh["seq"], seqs)
        self.assertNotIn(second["seq"], seqs)

    def test_retention_sweep_invalidates_cursor_after_interior_removal(self):
        import datetime as dt

        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        young_at = "2026-01-02T00:00:00+00:00"
        fresh_at = "2026-03-05T00:00:00+00:00"
        first = store.append("notes", {"title": "pinned"}, "operator", now=old_at)
        second = store.append("notes", {"title": "expired"}, "operator", now=old_at)
        with store._locked():
            for seq in (first["seq"], second["seq"]):
                for reader in ("role:worker", "role:searcher"):
                    store._write_delivery("notes", seq, reader, "retention-test", young_at)
        referrer = store.append("notes", {"title": "unacked-pin"}, "role:worker",
                                now=young_at, refs=[first["id"]])
        args = {"queue": "notes", "query": {"select": ["seq"], "limit": 1}}
        with patch("mizu.kernel.queue_query.now", return_value=young_at):
            with patch("mizu.kernel.queues.clock", return_value=young_at):
                page = ctx.handle("queue_query", args)
        self.assertEqual(page["rows"][0]["seq"], referrer["seq"])
        key_path = self.project.root / "queues" / "notes" / "query-key.json"
        self.assertTrue(key_path.exists())
        stamp = dt.datetime.fromisoformat(fresh_at)
        with patch.object(store, "_remove_message", side_effect=RuntimeError("crash")):
            with store._locked():
                with self.assertRaisesRegex(RuntimeError, "crash"):
                    store._retain("notes", store.queues["notes"], stamp)
        self.assertTrue(key_path.exists())
        self.assertIsNotNone(store._message("notes", second["seq"]))
        with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
            with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                with self.assertRaisesRegex(Denied, "stale"):
                    ctx.handle("queue_query", {**args, "cursor": page["next"]})
        self.assertIsNone(store._message("notes", second["seq"]))

    def test_query_rejects_corrupt_retention_sweep_state(self):
        ctx, store = self.granted(), self.project.kernel_queues
        stamp = "2026-03-05T00:00:00Z"
        store.append("notes", {"title": "live"}, "operator", now=stamp)
        path = self.project.root / "queues" / "notes" / "retain.json"
        for state in ({"seq": 0, "sweep": 1},
                      {"seq": 0, "scanned": 1, "sweep": 3}):
            atomic_write(path, canonical(state))
            with patch("mizu.kernel.queue_query.now", return_value=stamp):
                with patch("mizu.kernel.queues.clock", return_value=stamp):
                    with self.assertRaisesRegex(Denied, "Corrupt retained queue boundary"):
                        ctx.handle("queue_query", {"queue": "notes",
                                                    "query": {"select": ["seq"]}})

    def test_retention_advances_past_a_referenced_prefix(self):
        """A pinned oldest row must not stall bounded retention of later rows."""
        import datetime as dt

        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        fresh_at = "2026-03-05T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=old_at):
            messages = [store.append("notes", {"title": f"old{i}"}, "operator", now=old_at)
                        for i in range(400)]
        with store._locked():
            for message in messages:
                for reader in ("role:worker", "role:searcher"):
                    store._write_delivery("notes", message["seq"], reader, "retention-test", old_at)
        with patch("mizu.kernel.queues.clock", return_value=old_at):
            referrer = store.append("notes", {"title": "pin"}, "role:worker",
                                    now=fresh_at, refs=[messages[0]["id"]])
        stamp = dt.datetime.fromisoformat(fresh_at)
        # The referrer append already cleaned one window. Simulate a crash
        # after the next tail's write-ahead but before its first unlink; later
        # sweeps must revisit rows covered by that new high-water.
        with patch.object(store, "_remove_message", side_effect=RuntimeError("crash")):
            with store._locked():
                with self.assertRaisesRegex(RuntimeError, "crash"):
                    store._retain("notes", store.queues["notes"], stamp)
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertEqual(prefix, 0)
        self.assertGreater(scanned, MAX_RETENTION_SCAN)
        self.assertIsNotNone(store._message("notes", messages[MAX_RETENTION_SCAN]["seq"]))
        for _ in range(3):
            with patch.object(store, "_message", wraps=store._message) as counted:
                with store._locked():
                    store._retain("notes", store.queues["notes"], stamp)
                self.assertLessEqual(counted.call_count, MAX_RETENTION_SCAN + 2)
        self.assertIsNotNone(store._message("notes", messages[0]["seq"]))
        for message in messages[256:]:
            self.assertIsNone(store._message("notes", message["seq"]))
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertEqual(prefix, 0)
        self.assertGreaterEqual(scanned, messages[-1]["seq"])
        self.assertIsNotNone(store._message("notes", referrer["seq"]))
        retain_path = self.project.root / "queues" / "notes" / "retain.json"
        self.assertLessEqual(retain_path.stat().st_size, 128)
        retained = read_json(retain_path)
        self.assertLessEqual(set(retained), {"seq", "scanned", "sweep"})
        self.assertIn("sweep", retained)
        with patch.object(store, "_retain", return_value=None):
            with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
                with patch("mizu.kernel.queues.clock", return_value=fresh_at):
                    page = ctx.handle("queue_query", {"queue": "notes",
                                                       "query": {"select": ["seq"], "limit": 10}})
        self.assertEqual(page["rows"][0]["seq"], referrer["seq"])
        # Releasing the live reference lets a prefix pass catch up through the
        # already-retained holes; the pin is rechecked rather than forgotten.
        self.granted().handle("queue_remove", {"id": referrer["id"]})
        for _ in range(10):
            with store._locked():
                store._retain("notes", store.queues["notes"], stamp)
        self.assertGreaterEqual(store._retained("notes"), referrer["seq"])

    def test_retention_work_and_state_remains_bounded(self):
        """Retention does bounded reads and keeps bounded durable state."""
        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        fresh_at = "2026-03-05T00:00:00+00:00"
        # More than one scan window plus holes: still bounded per query.
        total = 300
        appended = []
        for index in range(total):
            appended.append(store.append("notes", {"title": f"m{index}"},
                                         "operator", now=old_at))
        with patch("mizu.kernel.queues.clock", return_value="2026-01-02T00:00:00Z"):
            ctx.handle("queue_read", {"queue": "notes"})
            self.granted("searcher").handle("queue_read", {"queue": "notes"})
        args = {"queue": "notes", "query": {"select": ["seq"], "limit": 10}}
        with patch("mizu.kernel.queues.clock", return_value=fresh_at):
            with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
                with patch.object(store, "_message", wraps=store._message) as counted:
                    page = ctx.handle("queue_query", args)
                    # Bounded work: one retention window plus one page window.
                    self.assertLessEqual(counted.call_count, 256 + 64 + 10)
        # Bounded state: one small progress file, no per-message proof files.
        retain_path = self.project.root / "queues" / "notes" / "retain.json"
        self.assertTrue(retain_path.exists())
        self.assertLessEqual(retain_path.stat().st_size, 128)
        prefix, scanned, _legacy, _sweep = store._retention_bounds("notes")
        self.assertGreaterEqual(scanned, prefix)
        pruned_dir = self.project.root / "queues" / "notes" / "pruned"
        if pruned_dir.exists():
            self.assertEqual(list(pruned_dir.glob("*.json")), [])
        # Holes count against the 64-candidate budget but do not rescan:
        # a second identical query replays without extra unbounded reads.
        with patch("mizu.kernel.queues.clock", return_value=fresh_at):
            with patch("mizu.kernel.queue_query.now", return_value=fresh_at):
                with patch.object(store, "_message", wraps=store._message) as counted2:
                    again = ctx.handle("queue_query", args)
                    self.assertEqual(again["rows"], page["rows"])
                    self.assertLessEqual(counted2.call_count, 256 + 64 + 10)

    def test_query_allows_pruned_literal_as_body_value(self):
        """A body value "pruned" is ordinary data, not a reserved reference."""
        ctx = self.granted()
        message = ctx.handle("queue_write", {"queue": "notes",
                                             "body": {"title": "pruned"}})
        args = {"queue": "notes", "query": {"select": ["seq", "body.title"]}}
        rows = ctx.handle("queue_query", args)["rows"]
        self.assertIn({"seq": message["seq"], "body.title": "pruned"}, rows)
        where_value = {"op": "eq", "field": "body.title", "value": "pruned"}
        matched = ctx.handle("queue_query", {"queue": "notes",
                                             "query": {"select": ["seq"],
                                                       "where": where_value}})["rows"]
        self.assertEqual(matched, [{"seq": message["seq"]}])
        # True references to the reserved internal field are still rejected.
        with self.assertRaisesRegex(Denied, "reserved"):
            ctx.handle("queue_query", {"queue": "notes",
                                       "query": {"select": ["pruned"]}})
        with self.assertRaisesRegex(Denied, "reserved"):
            ctx.handle("queue_query", {"queue": "notes",
                                       "query": {"where": {"op": "eq",
                                                           "field": "pruned",
                                                           "value": False}}})

    def test_refs_and_directions(self):
        ctx = self.granted()
        target = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "target"}})
        reply = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "reply"},
                                           "refs": [target["id"]]})
        self.assertEqual([m["id"] for m in ctx.handle(
            "message_refs", {"id": reply["id"], "direction": "from"})["messages"]],
            [target["id"]])
        self.assertEqual([m["id"] for m in ctx.handle(
            "message_refs", {"id": target["id"], "direction": "to"})["messages"]],
            [reply["id"]])

    def test_message_refs_withholds_pending_body_and_credits_due(self):
        ctx = self.granted()
        pending = ctx.handle("queue_write", {
            "queue": "notes", "body": {"title": "pending"},
            "deliver_at": "2099-01-01T00:00:00+00:00"})
        reply = ctx.handle("queue_write", {
            "queue": "notes", "body": {"title": "reply"}, "refs": [pending["id"]]})
        store = self.project.kernel_queues
        # An append credits its author; clear that fact so the listing below
        # is the first actual handoff of the due reply body.
        store._remove_delivery("notes", reply["seq"])
        rows = ctx.handle("message_refs", {"id": reply["id"], "direction": "from"})["messages"]
        self.assertEqual([m["id"] for m in rows], [pending["id"]])
        self.assertNotIn("body", rows[0])
        self.assertFalse(store.delivered("notes", pending["seq"], "role:worker"))
        rows = ctx.handle("message_refs", {"id": pending["id"], "direction": "to"})["messages"]
        self.assertEqual(rows, [reply])
        self.assertTrue(store.delivered("notes", reply["seq"], "role:worker"))
        self.assertEqual(self.delivery_unit("notes", reply["seq"]), ctx.run_dir.name)

    def test_capability_and_queue_grants(self):
        denied = self.context("consult")
        with self.assertRaisesRegex(Denied, "no capability"):
            denied.handle("queue_write", {"queue": "notes", "body": {"title": "x"}})
        with self.assertRaisesRegex(Denied, "may not write"):
            self.granted("searcher").handle("queue_write",
                                          {"queue": "notes", "body": {"title": "x"}})
        with self.assertRaisesRegex(Denied, "may not read"):
            self.granted().handle("queue_read", {"queue": "sealed"})
        with self.assertRaisesRegex(Denied, "Undeclared queue"):
            self.granted().handle("queue_read", {"queue": "missing"})

    def test_no_actor_argument_and_bounds(self):
        ctx = self.granted()
        with self.assertRaisesRegex(Denied, "Invalid fields"):
            ctx.handle("queue_write", {"queue": "notes", "body": {"title": "x"},
                                       "actor": "role:reader"})
        with self.assertRaisesRegex(Denied, "Invalid fields"):
            ctx.handle("queue_read", {"queue": "notes", "role": "reader"})
        with self.assertRaisesRegex(Denied, "Out-of-range integer"):
            ctx.handle("queue_read", {"queue": "notes", "limit": 0})
        with self.assertRaisesRegex(Denied, "Unsupported value"):
            ctx.handle("message_refs", {"id": "0" * 32, "direction": "sideways"})

    def test_remove_delete_and_minimal_removed_view(self):
        ctx = self.granted()
        message = ctx.handle("queue_write", {"queue": "notes", "body": {"title": "gone"}})
        store = self.project.kernel_queues
        store._remove_delivery("notes", message["seq"])
        self.assertFalse(store.delivered("notes", message["seq"], "role:worker"))
        removed = ctx.handle("queue_remove", {"id": message["id"]})
        self.assertEqual(removed["id"], message["id"])
        self.assertEqual(removed["seq"], message["seq"])
        self.assertEqual(removed["queue"], "notes")
        self.assertEqual(removed["removed"]["by"], "role:worker")
        self.assertTrue(removed["removed"]["at"])
        self.assertNotIn("body", removed)
        view = ctx.handle("message_read", {"id": message["id"]})
        self.assertEqual(view, removed)
        self.assertNotIn("body", view)
        refs = ctx.handle("message_refs", {"id": message["id"], "direction": "from"})
        self.assertNotIn(refs["messages"], [message])

        # A second removal through the model-facing tool yields the same shape
        # (only who/when and the id differ), with no separate I/O path.
        second = store.append("notes", {"title": "second"}, "operator")
        removal = ctx.handle("queue_remove", {"id": second["id"]})
        self.assertEqual(set(removal), set(removed))
        self.assertEqual(removal["removed"]["by"], "role:worker")
        self.assertEqual(ctx.handle("message_read", {"id": second["id"]}), removal)
        self.assertEqual(ctx.handle("queue_read", {"queue": "notes"})["messages"], [])
        with self.assertRaisesRegex(Denied, "removed and cannot be reused"):
            ctx.handle("queue_write", {"queue": "notes", "body": {"title": "again"},
                                       "id": message["id"]})

    def test_remove_requires_capability_before_kernel_io(self):
        message = self.project.kernel_queues.append("notes", {"title": "kept"}, "operator")
        denied = self.context("consult")
        with patch.object(self.project.kernel_queues, "remove") as remove:
            with self.assertRaisesRegex(Denied, "no capability"):
                denied.handle("queue_remove", {"id": message["id"]})
            remove.assert_not_called()

    def test_remove_requires_declared_authority(self):
        message = self.project.kernel_queues.append("sealed", {}, "operator")
        with self.assertRaisesRegex(Denied, "may not remove sealed"):
            self.granted().handle("queue_remove", {"id": message["id"]})

    def test_remove_definition_and_mutation_classification(self):
        self.assertIn("queue_remove", DEFINITIONS)
        description = DEFINITIONS["queue_remove"][0]
        self.assertIn("remove_wake", description)
        self.assertIn("already received the message is woken", description)
        self.assertIn("readers that did not receive it get no wake", description)
        self.assertTrue(operation_allowed("queue_remove", {"queues"}))
        self.assertFalse(operation_allowed("queue_remove", set()))
        self.assertIn("mizu_queue_remove",
                      {tool["name"] for tool in tool_definitions(("queues",))})
        self.assertNotIn("queue_remove", OBSERVATIONAL_OPS)
        schema = DEFINITIONS["queue_remove"][1]
        validate({"id": "a" * 32}, schema)
        with self.assertRaisesRegex(Denied, "missing"):
            validate({}, schema)
        for bad in ("a" * 31, "z" * 32, "A" * 32, {"id": 1}):
            with self.subTest(id=bad), self.assertRaises(Denied):
                validate(bad, schema)

    def test_query_unanswered_anti_join_pages_including_delivered(self):
        """An author-filtered anti-join pages delivered rows without crediting."""
        ctx, store = self.granted(), self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-02T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=old_at):
            asked = [store.append("notes", {"title": f"q{i}"}, "operator", now=old_at)
                     for i in range(3)]
            answered = store.append("notes", {"title": "worker-reply"}, "role:worker",
                                    now=old_at, refs=[asked[0]["id"]])
            notes = store.queues["notes"]
            with patch.dict(store.queues, notes=dataclasses.replace(
                    notes, read=(*notes.read, "operator"))):
                other_author = store.append("notes", {"title": "operator-reply"}, "operator",
                                            now=old_at, refs=[asked[1]["id"]])
        # Deliver the target rows before observing them. The query must include
        # already-delivered rows and distinguish the requested author from
        # other readable authors' references.
        with patch("mizu.kernel.queues.clock", return_value=query_at):
            ctx.handle("queue_read", {"queue": "notes", "limit": 10})
        self.assertTrue(all(store.delivered("notes", row["seq"], "role:worker")
                            for row in asked))
        refs_by_worker = {
            "op": "not_exists", "relation": "references", "on": {"id": "to_id"},
            "where": {"op": "eq", "field": "author", "value": "role:worker"},
        }
        targets_only = {"op": "in", "field": "id", "values": [row["id"] for row in asked]}
        args = {"queue": "notes", "query": {
            "where": {"op": "and", "args": [targets_only, refs_by_worker]},
            "select": ["seq"], "limit": 1, "count": True}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                first = ctx.handle("queue_query", args)
        # Descending target order: q2 is first; q1 remains unanswered by the
        # worker despite an operator referrer; q0 is answered by the worker.
        self.assertEqual([row["seq"] for row in first["rows"]], [asked[2]["seq"]])
        self.assertTrue(first["pending"])
        self.assertIsNone(first["more"])
        self.assertIsNone(first["count"])
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                second = ctx.handle("queue_query", {**args, "cursor": first["next"]})
        self.assertEqual([row["seq"] for row in second["rows"]], [asked[1]["seq"]])
        self.assertTrue(second["pending"])
        self.assertIsNone(second["count"])
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                last = ctx.handle("queue_query", {**args, "cursor": second["next"]})
        self.assertEqual(last["rows"], [])
        self.assertFalse(last["pending"])
        self.assertFalse(last["more"])
        self.assertIsNone(last["next"])
        self.assertEqual(last["count"], 2)
        seen = [row["seq"] for row in first["rows"] + second["rows"] + last["rows"]]
        self.assertNotIn(asked[0]["seq"], seen)
        self.assertNotIn(answered["seq"], seen)
        self.assertNotIn(other_author["seq"], seen)
        # Replaying the same continuation deterministically returns page two.
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                self.assertEqual(ctx.handle("queue_query", {**args, "cursor": first["next"]}),
                                 second)

    def test_query_excludes_unreadable_referrers(self):
        """A referrer the caller may not read does not answer a message."""
        ctx, store = self.granted(), self.project.kernel_queues
        stamp = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-02T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=stamp):
            target = store.append("notes", {"title": "target"}, "operator", now=stamp)
            hidden = store.append("sealed", {"title": "hidden"}, "operator", now=stamp)
            # Bypass the append-time read check to model a grant that changed
            # after the pointer was written; the lookup must still filter it.
            store._add_ref(target["id"], hidden)
        where = {"op": "exists", "relation": "references", "on": {"id": "to_id"}}
        args = {"queue": "notes", "query": {"where": where, "select": ["seq"]}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                self.assertEqual(ctx.handle("queue_query", args)["rows"], [])
                anti = {"op": "not_exists", "relation": "references", "on": {"id": "to_id"}}
                unanswered = ctx.handle(
                    "queue_query", {"queue": "notes",
                                    "query": {"where": anti, "select": ["seq"]}})["rows"]
        self.assertEqual([row["seq"] for row in unanswered], [target["seq"]])
        # A reader of the hidden queue does see the answer.
        searcher = self.granted("searcher")
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                self.assertEqual(
                    [row["seq"] for row in searcher.handle("queue_query", args)["rows"]],
                    [target["seq"]])

    def test_query_recovers_legacy_pointers_without_history_scan(self):
        """Legacy pointers resolve author from one exact readable referrer."""
        ctx, store = self.granted("searcher"), self.project.kernel_queues
        stamp = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-02T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=stamp):
            target = store.append("notes", {"title": "target"}, "operator", now=stamp)
            notes = store.queues["notes"]
            with patch.dict(store.queues, notes=dataclasses.replace(
                    notes, read=(*notes.read, "operator"))):
                referrer = store.append("sealed", {"title": "reply"}, "operator",
                                        now=stamp, refs=[target["id"]])
            path = (self.project.root / "queues" / "refs" / target["id"] / "to.json")
            entries = read_json(path)
            self.assertEqual(len(entries), 1)
            self.assertIn("author", entries[0])
            del entries[0]["author"]
            atomic_write(path, canonical(entries))
        where = {"op": "exists", "relation": "references", "on": {"id": "to_id"},
                 "where": {"op": "eq", "field": "author", "value": "operator"}}
        args = {"queue": "notes", "query": {"where": where, "select": ["seq"]}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                with patch.object(store, "_message", wraps=store._message) as counted:
                    rows = ctx.handle("queue_query", args)["rows"]
                    exact_reads = [call for call in counted.call_args_list
                                   if call.args[:2] == ("sealed", referrer["seq"])]
                    self.assertEqual(len(exact_reads), 1)
        self.assertEqual([row["seq"] for row in rows], [target["seq"]])
        # Query observation recovers metadata without mutating the legacy file.
        self.assertNotIn("author", read_json(path)[0])
        # Corrupt authorized pointers fail closed.
        atomic_write(path, canonical([{"id": referrer["id"], "queue": "sealed",
                                       "seq": "oops", "author": "operator"}]))
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                with self.assertRaisesRegex(Denied, "Corrupt reference pointer"):
                    ctx.handle("queue_query", args)
        atomic_write(path, canonical([{"id": referrer["id"], "queue": "sealed",
                                       "seq": referrer["seq"], "author": "operator",
                                       "extra": "unexpected"}]))
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                with self.assertRaisesRegex(Denied, "Corrupt reference pointer"):
                    ctx.handle("queue_query", args)
        atomic_write(path, canonical([{"id": referrer["id"], "queue": "sealed",
                                       "seq": referrer["seq"], "author": "operator"},
                                      {"id": referrer["id"], "queue": "sealed",
                                       "seq": 999, "author": "operator"}]))
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                with self.assertRaisesRegex(Denied, "Conflicting reference pointer"):
                    ctx.handle("queue_query", args)

    def test_query_filters_indexed_authors_before_the_shared_row_budget(self):
        """A bounded target index may exceed the result budget without a false denial."""
        ctx, store = self.granted("searcher"), self.project.kernel_queues
        stamp = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-02T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=stamp):
            target = store.append("notes", {"title": "target"}, "operator", now=stamp)
            notes = store.queues["notes"]
            with patch.dict(store.queues, notes=dataclasses.replace(
                    notes, read=(*notes.read, "operator"))):
                for index in range(MAX_ROWS + 1):
                    store.append("sealed", {"title": f"other-{index}"}, "operator",
                                 now=stamp, refs=[target["id"]])
        unanswered = {
            "op": "not_exists", "relation": "references", "on": {"id": "to_id"},
            "where": {"op": "eq", "field": "author", "value": "role:worker"},
        }
        args = {"queue": "notes", "query": {
            "where": {"op": "and", "args": [
                {"op": "eq", "field": "id", "value": target["id"]}, unanswered]},
            "select": ["seq"]}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                self.assertEqual(ctx.handle("queue_query", args)["rows"],
                                 [{"seq": target["seq"]}])

    def test_query_cursor_stales_after_reference_and_delivery_changes(self):
        """Reference and delivery mutations retire the joined revision."""
        ctx, store = self.granted("searcher"), self.project.kernel_queues
        stamp = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-02T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=stamp):
            first = store.append("notes", {"title": "first"}, "operator", now=stamp)
            second = store.append("notes", {"title": "second"}, "operator", now=stamp)
        ref_where = {"op": "not_exists", "relation": "references", "on": {"id": "to_id"}}
        ref_args = {"queue": "notes", "query": {"where": ref_where, "select": ["seq"], "limit": 1}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                page = ctx.handle("queue_query", ref_args)
        self.assertTrue(page["pending"])
        # Add a cross-queue referrer so the root head and retention view stay
        # unchanged; only the joined relation's data revision can stale this.
        with patch("mizu.kernel.queues.clock", return_value=query_at):
            notes = store.queues["notes"]
            with patch.dict(store.queues, notes=dataclasses.replace(
                    notes, read=(*notes.read, "operator"))):
                store.append("sealed", {"title": "reply"}, "operator", now=query_at,
                             refs=[second["id"]])
        self.assertEqual(store._head("notes"), 2)
        with self.assertRaisesRegex(Denied, "stale"):
            ctx.handle("queue_query", {**ref_args, "cursor": page["next"]})

        del_where = {"op": "not_exists", "relation": "deliveries", "on": {"id": "msg_id"}}
        del_args = {"queue": "notes", "query": {"where": del_where, "select": ["seq"], "limit": 1}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                delivered_page = ctx.handle("queue_query", del_args)
        self.assertTrue(delivered_page["pending"])
        with patch("mizu.kernel.queues.clock", return_value=query_at):
            store.record_delivery("notes", first["seq"], "role:searcher", "test-unit", now=query_at)
        with self.assertRaisesRegex(Denied, "stale"):
            ctx.handle("queue_query", {**del_args, "cursor": delivered_page["next"]})

    def test_delivery_join_rejects_unindexed_outer_fields_before_housekeeping(self):
        """Body values are not delivery indexes; reject before reading storage."""
        ctx, store = self.granted(), self.project.kernel_queues
        before = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-02T00:00:00+00:00"
        first = store.append("notes", {"title": "first", "seq": 99}, "operator", now=before)
        second = store.append("notes", {"title": "second", "seq": first["seq"]},
                              "operator", now=before)
        store.record_delivery("notes", first["seq"], "role:worker", "test-unit", now=query_at)

        unsupported = {"op": "exists", "relation": "deliveries",
                       "on": {"body.seq": "seq"}}
        for op in ("exists", "not_exists"):
            where = {**unsupported, "op": op}
            with self.subTest(op=op), patch.object(store, "_locked") as acquire:
                with self.assertRaisesRegex(Denied, "must map messages.id"):
                    ctx.handle("queue_query", {"queue": "notes", "query": {
                        "where": where, "select": ["seq"]}})
                acquire.assert_not_called()

        # The documented root-sequence index remains supported and finds the
        # delivered first row, not message two's body value of 1.
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                result = ctx.handle("queue_query", {"queue": "notes", "query": {
                    "where": {"op": "exists", "relation": "deliveries",
                              "on": {"seq": "seq"}},
                    "select": ["seq"]}})
        self.assertEqual(result["rows"], [{"seq": first["seq"]}])
        self.assertEqual(second["body"]["seq"], first["seq"])

        # With a root-key anchor, body.seq is an additional equality filter,
        # not a second delivery lookup. Neither row satisfies it here.
        constrained = {"op": "exists", "relation": "deliveries",
                       "on": {"id": "msg_id", "body.seq": "seq"}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                filtered = ctx.handle("queue_query", {"queue": "notes", "query": {
                    "where": constrained, "select": ["seq"]}})
        self.assertEqual(filtered["rows"], [])

    def test_query_cursor_stales_after_referrer_grant_changes(self):
        """Joined visibility binds read grants of referrer queues."""
        ctx, store = self.granted(), self.project.kernel_queues
        stamp = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-02T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=stamp):
            target = store.append("notes", {"title": "target"}, "operator", now=stamp)
            store.append("notes", {"title": "later"}, "operator", now=stamp)
            notes = store.queues["notes"]
            with patch.dict(store.queues, notes=dataclasses.replace(
                    notes, read=(*notes.read, "operator"))):
                store.append("sealed", {"title": "hidden"}, "operator", now=stamp,
                             refs=[target["id"]])
        args = {"queue": "notes", "query": {
            "where": {"op": "not_exists", "relation": "references", "on": {"id": "to_id"}},
            "select": ["seq"], "limit": 1}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                page = ctx.handle("queue_query", args)
        self.assertTrue(page["pending"])
        sealed = store.queues["sealed"]
        changed = dataclasses.replace(sealed, read=(*sealed.read, "role:worker"))
        with patch.dict(store.queues, sealed=changed):
            with self.assertRaisesRegex(Denied, "stale"):
                ctx.handle("queue_query", {**args, "cursor": page["next"]})

    def test_query_with_joins_writes_no_delivery_facts(self):
        """Delivery lookups are actor-scoped and joined reads are observational."""
        ctx, store = self.granted(), self.project.kernel_queues
        stamp = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-02T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=stamp):
            delivered = store.append("notes", {"title": "delivered"}, "operator", now=stamp)
            other_reader = store.append("notes", {"title": "other-reader"}, "operator", now=stamp)
            unread = store.append("notes", {"title": "unread"}, "operator", now=stamp)
            pending = store.append("notes", {"title": "pending"}, "operator", now=stamp,
                                  deliver_at="2026-01-03T00:00:00+00:00")
        with patch("mizu.kernel.queues.clock", return_value=query_at):
            store.record_delivery("notes", delivered["seq"], "role:worker", "test-unit", now=query_at)
            store.record_delivery("notes", other_reader["seq"], "role:searcher", "test-unit", now=query_at)
        ids = [row["id"] for row in (delivered, other_reader, unread, pending)]
        id_filter = {"op": "in", "field": "id", "values": ids}
        exists = {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"}}
        missing = {"op": "not_exists", "relation": "deliveries", "on": {"id": "msg_id"}}
        exists_args = {"queue": "notes", "query": {
            "where": {"op": "and", "args": [id_filter, exists]}, "select": ["seq"]}}
        missing_args = {"queue": "notes", "query": {
            "where": {"op": "and", "args": [id_filter, missing]}, "select": ["seq"]}}
        delivery_dir = self.project.root / "queues" / "notes" / "delivery"
        before = {path.relative_to(delivery_dir): path.read_bytes()
                  for path in delivery_dir.rglob("*.json")}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                delivered_rows = ctx.handle("queue_query", exists_args)["rows"]
                missing_rows = ctx.handle("queue_query", missing_args)["rows"]
        self.assertEqual([row["seq"] for row in delivered_rows], [delivered["seq"]])
        self.assertEqual({row["seq"] for row in missing_rows},
                         {other_reader["seq"], unread["seq"], pending["seq"]})
        after = {path.relative_to(delivery_dir): path.read_bytes()
                 for path in delivery_dir.rglob("*.json")}
        self.assertEqual(before, after)
        self.assertFalse(store.delivered("notes", unread["seq"], "role:worker"))
        self.assertFalse(store.delivered("notes", pending["seq"], "role:worker"))
        self.assertTrue(store.delivered("notes", other_reader["seq"], "role:searcher"))
        self.assertFalse(store.delivered("notes", other_reader["seq"], "role:worker"))

        # A future referrer remains discoverable as metadata, without exposing
        # its body or recording a delivery for it.
        with patch("mizu.kernel.queues.clock", return_value=stamp):
            target = store.append("notes", {"title": "target"}, "operator", now=stamp)
            notes = store.queues["notes"]
            with patch.dict(store.queues, notes=dataclasses.replace(
                    notes, read=(*notes.read, "operator"))):
                future_referrer = store.append(
                    "notes", {"title": "future reply"}, "operator", now=stamp,
                    deliver_at="2026-01-03T00:00:00+00:00", refs=[target["id"]])
        target_only = {"op": "eq", "field": "id", "value": target["id"]}
        has_ref = {"op": "exists", "relation": "references", "on": {"id": "to_id"},
                   "where": {"op": "eq", "field": "author", "value": "operator"}}
        args = {"queue": "notes", "query": {
            "where": {"op": "and", "args": [target_only, has_ref]}, "select": ["seq"]}}
        with patch("mizu.kernel.queue_query.now", return_value=query_at):
            with patch("mizu.kernel.queues.clock", return_value=query_at):
                self.assertEqual(ctx.handle("queue_query", args)["rows"], [{"seq": target["seq"]}])
        self.assertFalse(store.delivered("notes", future_referrer["seq"], "role:worker"))

    def test_query_rejects_unsupported_joins_before_housekeeping(self):
        """Unsupported lookup shapes fail without running retention."""
        ctx, store = self.granted(), self.project.kernel_queues
        with patch.object(store, "_locked") as acquire:
            with self.assertRaisesRegex(Denied, "must map to references"):
                ctx.handle("queue_query", {
                    "queue": "notes",
                    "query": {"where": {"op": "exists", "relation": "references",
                                        "on": {"id": "from_id"}}}})
            acquire.assert_not_called()
        with patch.object(store, "_locked") as acquire:
            with self.assertRaisesRegex(Denied, "not supported"):
                ctx.handle("queue_query", {
                    "queue": "notes",
                    "query": {"where": {"op": "exists", "relation": "nope",
                                        "on": {"id": "to_id"}}}})
            acquire.assert_not_called()
        with patch.object(store, "_locked") as acquire:
            with self.assertRaisesRegex(Denied, "must be 'messages'"):
                ctx.handle("queue_query", {"queue": "notes", "query": {"relation": "references"}})
            acquire.assert_not_called()
        nested = {"op": "and", "args": [
            {"op": "exists", "relation": "references", "on": {"id": "to_id"}},
            {"op": "exists", "relation": "deliveries", "on": {"id": "msg_id"},
             "where": {"op": "exists", "relation": "references",
                       "on": {"msg_id": "to_id"}}},
        ]}
        with patch.object(store, "_locked") as acquire:
            with self.assertRaisesRegex(Denied, "Nested queue-query joins"):
                ctx.handle("queue_query", {"queue": "notes", "query": {"where": nested}})
            acquire.assert_not_called()

    def test_definitions_grants_and_observational_classification(self):
        for name in ("queue_write", "queue_read", "queue_query", "message_read", "message_refs"):
            self.assertIn(name, DEFINITIONS)
            self.assertTrue(operation_allowed(name, {"queues"}))
            self.assertFalse(operation_allowed(name, set()))
        self.assertNotIn("queue_ack", DEFINITIONS)
        self.assertFalse(operation_allowed("queue_ack", {"queues"}))
        self.assertTrue({"queue_read", "queue_query", "message_read", "message_refs"} <= OBSERVATIONAL_OPS)
        self.assertNotIn("queue_write", OBSERVATIONAL_OPS)
        definitions = {tool["operation"] for tool in tool_definitions(("queues",))}
        self.assertTrue({"queue_write", "queue_read", "queue_query", "message_read",
                         "message_refs"} <= definitions)
        self.assertNotIn("queue_ack", definitions)


if __name__ == "__main__":
    unittest.main()
