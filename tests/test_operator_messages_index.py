"""Operator discovery without full-message reads during candidate selection.

Covers the maintained author-candidate path: zero-budget openings must not
read or decode full answer bodies; indexed candidates are checked through fixed
metadata slices, with bounded backfill and pagination. Replacement, removal,
retention and authorized previews remain consistent.
"""
import contextlib
import sqlite3
import dataclasses
from unittest.mock import patch

import support  # noqa: F401
from support import Fixture
from mizu.errors import Denied
from mizu import queue_facts
from mizu.kernel import parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import _AUTHOR_PREFIX_BYTES, _MESSAGE_SUFFIX_BYTES
from mizu.project import Project


AUTHOR_READ_BYTES = _AUTHOR_PREFIX_BYTES
SUFFIX_READ_BYTES = _MESSAGE_SUFFIX_BYTES + 1
CANDIDATE_READ_BYTES = AUTHOR_READ_BYTES + SUFFIX_READ_BYTES


QUEUES = {
    "notes": {
        "write": ["role:*", "operator", "host"],
        "read": ["role:worker", "operator"],
        "wake": ["role:worker"],
        "remove": ["operator"],
        "retain_days": 0,
        "schema": {"title": {"type": "string", "max": 80, "required": True}},
    },
    "big": {
        "write": ["role:*", "operator", "host"],
        "read": ["role:worker", "operator"],
        "retain_days": 0,
        "schema": {"blob": {"type": "string", "max": 400000, "required": True}},
    },
    "short": {
        "write": ["role:*", "operator"],
        "read": ["role:worker", "operator"],
        "retain_last": 2,
        "schema": {"title": {"type": "string", "max": 80, "required": True}},
    },
    "aging": {
        "write": ["role:*", "operator"],
        "read": ["role:worker", "operator"],
        "retain_days": 0,
        "operation_retain_days": 1,
        "schema": {"title": {"type": "string", "max": 80, "required": True}},
    },
}


class AuthorIndexFixture(Fixture):
    def setUp(self):
        super().setUp()
        self.config = dataclasses.replace(self.config, queues=parse_queues(QUEUES))
        self.project = Project(self.config, self.project.name)
        assert "queues" in self.config.roles["worker"].capabilities

    def write(self, queue, body, actor="operator", **options):
        return self.project.kernel_queues.append(queue, body, actor, **options)

    @contextlib.contextmanager
    def measured(self):
        """Count full message reads and peeked record bytes on this store."""
        store = self.project.kernel_queues
        calls = {"message": 0, "peek_calls": 0, "peek_bytes": 0, "prefix_calls": 0,
                 "suffix_calls": 0, "pointer_calls": 0, "metadata_bytes": 0}
        real_message = store._message
        real_pointer = store._id_pointer
        real_peek = store.peek_ref
        real_prefix = store._author_prefix
        real_suffix = store._message_suffix_id
        import mizu.kernel.queues as queue_module
        real_stream = queue_module.safe_read_stream

        def counting_stream(root, name, maximum, consume):
            def counted(stream):
                result = consume(stream)
                if isinstance(result, bytes):
                    calls["metadata_bytes"] += len(result)
                return result
            return real_stream(root, name, maximum, counted)

        def counting_message(queue, seq):
            calls["message"] += 1
            return real_message(queue, seq)

        def counting_peek(message_id, actor, *, max_bytes, now=None):
            info = real_peek(message_id, actor, max_bytes=max_bytes, now=now)
            calls["peek_calls"] += 1
            if isinstance(info, dict) and type(info.get("record_bytes")) is int:
                calls["peek_bytes"] += info["record_bytes"]
            return info

        def counting_prefix(queue, seq):
            calls["prefix_calls"] += 1
            return real_prefix(queue, seq)

        def counting_suffix(queue, seq):
            calls["suffix_calls"] += 1
            return real_suffix(queue, seq)

        def counting_pointer(message_id):
            calls["pointer_calls"] += 1
            return real_pointer(message_id)

        with patch.object(store, "_message", side_effect=counting_message), \
             patch.object(store, "peek_ref", side_effect=counting_peek), \
             patch.object(store, "_author_prefix", side_effect=counting_prefix), \
             patch.object(store, "_message_suffix_id", side_effect=counting_suffix), \
             patch.object(store, "_id_pointer", side_effect=counting_pointer), \
             patch("mizu.kernel.queues.safe_read_stream", side_effect=counting_stream):
            yield calls


class AuthorIndexTests(AuthorIndexFixture):
    def zero_budget(self):
        return dataclasses.replace(
            self.config.limits, queue_opening_messages=64, queue_opening_ref_bytes=0)

    def test_zero_budget_repeated_openings_avoid_full_message_reads(self):
        big = "x" * 300000
        first = self.write("big", {"blob": big})
        second = self.write("big", {"blob": big}, actor="role:worker")
        third = self.write("notes", {"title": "hello"})
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        with self.measured() as seen:
            rows = queue_facts.operator_messages(self.project, "worker")
            opening_calls = dict(seen)
        per_big = next(r for r in rows if r["queue"] == "big")
        self.assertEqual([m["id"] for m in per_big["messages"]], [first["id"]])
        for message in per_big["messages"]:
            self.assertEqual(message.get("body_omitted"), "budget")
            self.assertNotIn("body", message)
            self.assertNotIn("body_preview", message)
        self.assertNotIn(second["id"], [m["id"] for m in per_big["messages"]])
        per_notes = next(r for r in rows if r["queue"] == "notes")
        self.assertEqual([m["id"] for m in per_notes["messages"]], [third["id"]])
        # Backfill and the returned indexed candidates use bounded metadata
        # slices; no full message body or authorized preview is read.
        self.assertEqual(opening_calls["message"], 0)
        self.assertEqual(opening_calls["peek_bytes"], 0)
        self.assertEqual(opening_calls["prefix_calls"], 2)
        self.assertLessEqual(opening_calls["suffix_calls"], 5)
        self.assertLessEqual(opening_calls["metadata_bytes"],
                             3 * SUFFIX_READ_BYTES + 2 * CANDIDATE_READ_BYTES)
        with self.measured() as again:
            rows_again = queue_facts.operator_messages(self.project, "worker")
        self.assertEqual([[m["id"] for m in r["messages"]] for r in rows_again],
                         [[m["id"] for m in r["messages"]] for r in rows])
        self.assertEqual(again["message"], 0)
        self.assertEqual(again["peek_bytes"], 0)
        self.assertEqual(again["prefix_calls"], 2)
        self.assertEqual(again["suffix_calls"], 2)
        self.assertLessEqual(again["metadata_bytes"], 2 * CANDIDATE_READ_BYTES)

    def test_zero_budget_pagination_uses_bounded_metadata_reads(self):
        made = [self.write("notes", {"title": f"m{i}"}) for i in range(5)]
        self.write("notes", {"title": "worker-note"}, actor="role:worker")
        limits = dataclasses.replace(self.config.limits, queue_opening_messages=2,
                                     queue_opening_ref_bytes=0)
        self.project.config = dataclasses.replace(self.config, limits=limits)
        store = self.project.kernel_queues
        with self.measured() as seen:
            rows = queue_facts.operator_messages(self.project, "worker")
            per_queue = next(r for r in rows if r["queue"] == "notes")
            self.assertEqual(len(per_queue["messages"]), 2)
            self.assertTrue(per_queue["pending"])
            self.assertIsNotNone(per_queue["next"])
            seen_ids = [m["id"] for m in per_queue["messages"]]
            for message in per_queue["messages"]:
                self.assertEqual(message.get("body_omitted"), "budget")
            cursor, query = per_queue["next"], per_queue["query"]
            while cursor is not None:
                page = query_queue(store, "notes", "role:worker",
                                   query=dict(query), cursor=cursor)
                seen_ids.extend(row["id"] for row in page["rows"])
                cursor = page["next"]
                if not page["pending"]:
                    break
        self.assertEqual(sorted(seen_ids), sorted(m["id"] for m in made))
        self.assertEqual(seen["message"], 0)
        self.assertEqual(seen["peek_bytes"], 0)
        self.assertEqual(seen["prefix_calls"], 5)
        self.assertLessEqual(seen["suffix_calls"], 11)
        self.assertLessEqual(seen["metadata_bytes"],
                             6 * SUFFIX_READ_BYTES + 5 * CANDIDATE_READ_BYTES)

    def test_pre_upgrade_history_backfills_without_body_reads(self):
        first = self.write("notes", {"title": "before-upgrade"})
        self.write("notes", {"title": "worker-chatter"}, actor="role:worker")
        # Simulate pre-upgrade history: no author index exists yet.
        for queue in ("notes", "big", "short", "aging"):
            path = self.project.root / "queues" / queue / "author-index.sqlite3"
            for suffix in ("", "-journal"):
                target = path.with_name(path.name + suffix)
                if target.exists():
                    target.unlink()
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        with self.measured() as seen:
            rows = queue_facts.operator_messages(self.project, "worker")
            # A second unchanged opening must already be steady state.
            rows_again = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        self.assertEqual([m["id"] for m in per_queue["messages"]], [first["id"]])
        self.assertEqual([[m["id"] for m in r["messages"]] for r in rows_again],
                         [[m["id"] for m in r["messages"]] for r in rows])
        self.assertEqual(seen["message"], 0)
        self.assertEqual(seen["peek_bytes"], 0)
        # Pre-upgrade history classifies from small operation facts plus one
        # bounded tail per retained sequence; the second opening is steady.
        self.assertEqual(seen["prefix_calls"], 2)
        self.assertLessEqual(seen["suffix_calls"], 4)
        self.assertLessEqual(seen["metadata_bytes"],
                             2 * SUFFIX_READ_BYTES + 2 * CANDIDATE_READ_BYTES)
        with self.measured() as steady:
            queue_facts.operator_messages(self.project, "worker")
        self.assertEqual(steady["message"], 0)
        self.assertEqual(steady["peek_bytes"], 0)
        self.assertEqual(steady["prefix_calls"], 1)
        self.assertEqual(steady["suffix_calls"], 1)
        self.assertLessEqual(steady["metadata_bytes"], CANDIDATE_READ_BYTES)

    def test_append_after_missing_index_does_not_skip_prior_operator(self):
        first = self.write("notes", {"title": "before-upgrade"})
        path = self.project.root / "queues" / "notes" / "author-index.sqlite3"
        for suffix in ("", "-journal"):
            target = path.with_name(path.name + suffix)
            if target.exists():
                target.unlink()
        second = self.write("notes", {"title": "after-upgrade"})
        self.write("notes", {"title": "worker-after-upgrade"}, actor="role:worker")
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        with self.measured() as seen:
            rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        self.assertEqual([m["id"] for m in per_queue["messages"]],
                         [second["id"], first["id"]])
        self.assertEqual(seen["message"], 0)
        self.assertEqual(seen["peek_bytes"], 0)

    def test_existing_author_index_tracks_later_appends(self):
        first = self.write("notes", {"title": "first"})
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        queue_facts.operator_messages(self.project, "worker")  # build the index
        second = self.write("notes", {"title": "second"})
        self.write("notes", {"title": "worker"}, actor="role:worker")
        with self.measured() as seen:
            rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        self.assertEqual([m["id"] for m in per_queue["messages"]],
                         [second["id"], first["id"]])
        self.assertEqual(seen["message"], 0)
        self.assertEqual(seen["peek_bytes"], 0)
        self.assertLessEqual(seen["metadata_bytes"], 2 * CANDIDATE_READ_BYTES)

    def test_generic_author_metadata_query_is_not_role_specific(self):
        made = self.write("notes", {"title": "worker-authored"}, actor="role:worker")
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        queue_facts.operator_messages(self.project, "worker")  # build the shared author index
        query = {
            "where": {"op": "and", "args": [
                {"op": "eq", "field": "author", "value": "role:worker"},
                {"op": "eq", "field": "removed", "value": False},
                {"op": "eq", "field": "replaced_by", "value": None},
            ]},
            "select": ["id", "seq", "queue", "author"],
            "limit": 4,
        }
        with self.measured() as seen:
            page = query_queue(self.project.kernel_queues, "notes", "role:worker", query=query)
        self.assertEqual([(row["id"], row["author"]) for row in page["rows"]],
                         [(made["id"], "role:worker")])
        self.assertEqual(seen["message"], 0)
        self.assertLessEqual(seen["metadata_bytes"], CANDIDATE_READ_BYTES)

    def test_replacement_removal_and_retention_avoid_full_message_reads(self):
        first = self.write("notes", {"title": "v1"})
        second = self.write("notes", {"title": "v2"}, replaces=first["id"])
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        with self.measured() as seen:
            rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        self.assertEqual([m["id"] for m in per_queue["messages"]], [second["id"]])
        self.assertEqual(seen["message"], 0)
        self.assertEqual(seen["peek_bytes"], 0)
        self.assertEqual(seen["prefix_calls"], 1)
        self.assertLessEqual(seen["suffix_calls"], 3)
        self.assertLessEqual(seen["metadata_bytes"],
                             3 * SUFFIX_READ_BYTES + CANDIDATE_READ_BYTES)
        self.project.kernel_queues.remove(second["id"], "operator")
        with self.measured() as after_remove:
            rows = queue_facts.operator_messages(self.project, "worker")
        self.assertNotIn("notes", [r["queue"] for r in rows if r["messages"]])
        self.assertEqual(after_remove["message"], 0)
        self.assertEqual(after_remove["peek_bytes"], 0)
        self.assertEqual(after_remove["prefix_calls"], 0)
        self.assertEqual(after_remove["suffix_calls"], 0)
        # Retention pruning retires the oldest operator candidate as well.
        kept = [self.write("short", {"title": f"k{i}"}) for i in range(3)]
        with self.measured() as after_retain:
            rows = queue_facts.operator_messages(self.project, "worker")
        per_short = next(r for r in rows if r["queue"] == "short")
        self.assertEqual([m["id"] for m in per_short["messages"]],
                         [kept[2]["id"], kept[1]["id"]])
        self.assertEqual(after_retain["message"], 0)
        self.assertEqual(after_retain["peek_bytes"], 0)
        self.assertEqual(after_retain["prefix_calls"], 2)
        self.assertLessEqual(after_retain["suffix_calls"], 4)
        self.assertLessEqual(after_retain["metadata_bytes"],
                             2 * SUFFIX_READ_BYTES + 2 * CANDIDATE_READ_BYTES)

    def test_expired_operations_still_found_with_bounded_prefix_only(self):
        store = self.project.kernel_queues
        old_at = "2026-01-01T00:00:00+00:00"
        query_at = "2026-01-04T00:00:00+00:00"
        with patch("mizu.kernel.queues.clock", return_value=old_at):
            made = self.write("aging", {"title": "old-operator"}, now=old_at)
            self.write("aging", {"title": "old-worker"}, actor="role:worker", now=old_at)
        for suffix in ("", "-journal"):
            path = self.project.root / "queues" / "aging" / "author-index.sqlite3"
            target = path.with_name(path.name + suffix)
            if target.exists():
                target.unlink()
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        with patch("mizu.kernel.queues.clock", return_value=query_at), \
             patch("mizu.kernel.queue_query.now", return_value=query_at):
            with self.measured() as seen:
                rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "aging")
        self.assertEqual([m["id"] for m in per_queue["messages"]], [made["id"]])
        self.assertEqual(seen["message"], 0)
        self.assertEqual(seen["peek_bytes"], 0)
        # The expired operation facts require only bounded prefix/tail reads;
        # no general message decode or body preview is needed.
        self.assertLessEqual(seen["prefix_calls"], 3)
        self.assertLessEqual(seen["suffix_calls"], 3)
        self.assertLessEqual(seen["metadata_bytes"], 3 * CANDIDATE_READ_BYTES)

    def test_large_history_backfills_bounded_and_keeps_opening_page_available(self):
        made = [self.write("notes", {"title": f"bulk-{i:03d}"}) for i in range(70)]
        for queue in ("notes", "big", "short", "aging"):
            path = self.project.root / "queues" / queue / "author-index.sqlite3"
            for suffix in ("", "-journal"):
                target = path.with_name(path.name + suffix)
                if target.exists():
                    target.unlink()
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        store = self.project.kernel_queues
        with self.measured() as seen:
            rows = queue_facts.operator_messages(self.project, "worker")
            per_queue = next(r for r in rows if r["queue"] == "notes")
            self.assertNotIn("error", per_queue)
            self.assertEqual(len(per_queue["messages"]), 64)
            self.assertTrue(per_queue["pending"])
            self.assertIsNotNone(per_queue["next"])
            seen_ids = [message["id"] for message in per_queue["messages"]]
            cursor = per_queue["next"]
            page = query_queue(store, "notes", "role:worker",
                               query=dict(per_queue["query"]), cursor=cursor)
            seen_ids.extend(row["id"] for row in page["rows"])
            self.assertFalse(page["pending"])
        self.assertEqual(seen_ids, [message["id"] for message in reversed(made)])
        # One bounded backfill window and one bounded metadata scan served the
        # opening while keeping bodies out of the general message decoder.
        self.assertEqual(seen["message"], 0)
        self.assertEqual(seen["peek_bytes"], 0)
        self.assertLessEqual(seen["suffix_calls"], 140)
        self.assertLessEqual(seen["prefix_calls"], 70)
        self.assertLessEqual(seen["metadata_bytes"],
                             140 * SUFFIX_READ_BYTES + 70 * AUTHOR_READ_BYTES)
        with self.measured() as steady:
            rows_again = queue_facts.operator_messages(self.project, "worker")
        self.assertEqual([[m["id"] for m in r["messages"]] for r in rows_again],
                         [[m["id"] for m in r["messages"]] for r in rows])
        self.assertEqual(steady["message"], 0)
        self.assertEqual(steady["peek_bytes"], 0)
        self.assertEqual(steady["prefix_calls"], 64)
        self.assertEqual(steady["suffix_calls"], 64)
        self.assertLessEqual(steady["metadata_bytes"], 64 * CANDIDATE_READ_BYTES)

    def test_suffix_ignores_id_lookalikes_in_large_body(self):
        lookalikes = " ".join(f'"id":"{index:032x}"' for index in range(500))
        made = self.write("big", {"blob": lookalikes})
        query = queue_facts.operator_message_query(10)
        with self.measured() as seen:
            page = query_queue(self.project.kernel_queues, "big", "role:worker", query=query)
        self.assertEqual([row["id"] for row in page["rows"]], [made["id"]])
        # One pointer validates the suffix id, another validates the index
        # backfill, and one validates the returned candidate; body lookalikes
        # must not trigger per-fragment sidecar reads.
        self.assertLessEqual(seen["pointer_calls"], 4)
        self.assertEqual(seen["message"], 0)
        self.assertLessEqual(seen["metadata_bytes"],
                             2 * SUFFIX_READ_BYTES + AUTHOR_READ_BYTES)

    def test_rebuild_handles_references_after_top_level_message_id(self):
        first = self.write("notes", {"title": "first"})
        second = self.write("notes", {"title": "references-first"}, refs=[first["id"]])
        path = self.project.root / "queues" / "notes" / "author-index.sqlite3"
        for suffix in ("", "-journal"):
            target = path.with_name(path.name + suffix)
            if target.exists():
                target.unlink()
        rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(row for row in rows if row["queue"] == "notes")
        self.assertEqual([message["id"] for message in per_queue["messages"]],
                         [second["id"], first["id"]])

    def test_missing_index_table_fails_closed_instead_of_recreating(self):
        self.write("notes", {"title": "indexed"})
        self.project.config = dataclasses.replace(self.config, limits=self.zero_budget())
        queue_facts.operator_messages(self.project, "worker")
        path = self.project.root / "queues" / "notes" / "author-index.sqlite3"
        with contextlib.closing(sqlite3.connect(path)) as db, db:
            db.execute("DROP TABLE author_keys")
        with self.assertRaises(Denied):
            query_queue(self.project.kernel_queues, "notes", "role:worker",
                        query=queue_facts.operator_message_query(10))

    def test_corrupt_author_candidate_fails_closed_before_attributing_message(self):
        made = self.write("notes", {"title": "worker-authored"}, actor="role:worker")
        query = queue_facts.operator_message_query(10)
        store = self.project.kernel_queues
        query_queue(store, "notes", "role:worker", query=query)  # build the index
        path = self.project.root / "queues" / "notes" / "author-index.sqlite3"
        with contextlib.closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE author_keys SET author=? WHERE seq=?", ("operator", made["seq"]))
        with self.measured() as seen, self.assertRaises(Denied):
            query_queue(store, "notes", "role:worker", query=query)
        self.assertEqual(seen["message"], 0)
        self.assertEqual(seen["prefix_calls"], 1)
        self.assertEqual(seen["suffix_calls"], 1)
        self.assertLessEqual(seen["metadata_bytes"], CANDIDATE_READ_BYTES)

    def test_missing_record_fails_closed_after_indexing(self):
        made = self.write("notes", {"title": "missing-record"})
        query = queue_facts.operator_message_query(10)
        store = self.project.kernel_queues
        query_queue(store, "notes", "role:worker", query=query)
        path = self.project.root / "queues" / "notes" / "messages" / f"{made['seq']:020d}.json"
        path.unlink()
        with self.assertRaises(Denied):
            query_queue(store, "notes", "role:worker", query=query)

    def test_preview_budget_uses_only_authorized_peek_ref(self):
        first = self.write("notes", {"title": "hello-preview"})
        self.project.config = dataclasses.replace(self.config, limits=self.config.limits)
        with self.measured() as seen:
            rows = queue_facts.operator_messages(self.project, "worker")
        per_queue = next(r for r in rows if r["queue"] == "notes")
        entry = next(m for m in per_queue["messages"] if m["id"] == first["id"])
        self.assertIn("hello-preview", entry["body_preview"])
        # Bodies arrive only through the authorized peek path for matched
        # operator records; candidate discovery itself reads no bodies.
        self.assertEqual(seen["message"], 0)
        self.assertGreater(seen["peek_bytes"], 0)
        self.assertLessEqual(seen["metadata_bytes"],
                             2 * SUFFIX_READ_BYTES + AUTHOR_READ_BYTES)
