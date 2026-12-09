"""Exercise the pure queue-side worker scope revision planner."""
from copy import deepcopy
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import tomllib
import unittest
from unittest.mock import patch

import support  # noqa: F401 (puts src on the path)
from mizu.kernel import QueueStore, parse_queues
from mizu.kernel.queue_query import query_queue

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples" / "development"
with patch.object(sys, "path", [str(EXAMPLE), *sys.path]):
    import convert_work
    import work_revisions
    import work_transitions
    import work_view

QUEUES = tomllib.loads((EXAMPLE / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
ITEM = "wi_" + "f" * 32
WORKER = "role:worker"
ORIGIN = '"source-message"\n'
SEED_ID = "1" * 32
EVENT_ID = "2" * 32


class ScopeRevisionTest(unittest.TestCase):
    def setUp(self):
        self.store = QueueStore(Path(self.enterContext(TemporaryDirectory())), parse_queues(QUEUES))
        self.lookup = partial(self.store.message, actor=WORKER)
        self.store.append("work", {
            "kind": "item", "item": ITEM, "rev": 1, "status": "open",
            "title": "Example", "body": "Description", "scope": "Accepted scope",
            "origin": ORIGIN,
        }, WORKER, refs=[], id=SEED_ID)

    def thread(self):
        def query(args):
            return query_queue(self.store, args["queue"], WORKER,
                               query=args["query"], cursor=args.get("cursor"))
        return work_view.project_thread(query, ITEM, SCHEMA, message_lookup=self.lookup)

    def test_scope_change_plan_appends_and_replays(self):
        plan = work_revisions.plan_scope_revision(
            self.thread(), expected_rev=1, event_id=EVENT_ID,
            scope="Refined scope", reason="Clarified ownership", schema=SCHEMA)
        self.assertEqual(plan, {
            "id": EVENT_ID, "refs": [SEED_ID],
            "body": {"item": ITEM, "title": "Example", "body": "Description",
                     "scope": "Refined scope", "kind": "transition", "status": "open",
                     "rev": 2, "reason": "Clarified ownership"},
        })
        self.assertEqual(work_revisions.plan_scope_revision(
            self.thread(), expected_rev=1, event_id=EVENT_ID,
            scope="Refined scope", reason="Clarified ownership", schema=SCHEMA), plan)
        self.store.append("work", actor=WORKER, **plan)
        after = self.thread()
        self.assertEqual(after["item"]["rev"], 2)
        self.assertEqual(after["item"]["scope"], "Refined scope")
        self.assertEqual(after["item"]["title"], "Example")
        self.assertEqual(after["item"]["body"], "Description")
        self.assertEqual(after["item"]["origin"], ORIGIN)
        self.assertEqual(after["item"]["status"], "open")
        self.assertEqual(after["events"][-1][0]["refs"], [SEED_ID])

    def test_scope_change_preserves_existing_smoke_refs(self):
        self.store = QueueStore(Path(self.enterContext(TemporaryDirectory())), parse_queues(QUEUES))
        self.lookup = partial(self.store.message, actor=WORKER)
        pin = "a" * 32
        self.store.append("work", {
            "kind": "item", "item": ITEM, "rev": 1, "status": "open",
            "title": "Example", "body": "Description", "scope": "Accepted scope",
            "origin": ORIGIN, "smoke_refs": [pin],
        }, WORKER, refs=[], id=SEED_ID)

        plan = work_revisions.plan_scope_revision(
            self.thread(), expected_rev=1, event_id=EVENT_ID,
            scope="Refined scope", reason="Clarified ownership", schema=SCHEMA)
        self.assertEqual(plan["body"]["smoke_refs"], [pin])
        self.store.append("work", actor=WORKER, **plan)
        self.assertEqual(self.thread()["item"]["smoke_refs"], [pin])

    def test_transition_builder_inherits_pins_and_allows_explicit_release(self):
        current = {"item": ITEM, "rev": 2, "status": "doing", "holder": WORKER,
                   "title": "Example", "body": "Description", "scope": "Scope",
                   "smoke_refs": ["a" * 32]}
        inherited = work_transitions.transition_body(current, status="open")
        self.assertEqual(inherited["smoke_refs"], current["smoke_refs"])
        cleared = work_transitions.transition_body(current, status="open", smoke_refs=[])
        self.assertEqual(cleared["smoke_refs"], [])
        without_pins = {key: value for key, value in current.items() if key != "smoke_refs"}
        self.assertNotIn(
            "smoke_refs", work_transitions.transition_body(without_pins, status="open"))

    def test_unsealed_host_archive_refuses_scope_append_before_replay_breaks(self):
        self.store = QueueStore(Path(self.enterContext(TemporaryDirectory())), parse_queues(QUEUES))
        self.lookup = partial(self.store.message, actor="host")
        seed_id = convert_work.legacy_chain_message_id(ITEM, 1, "item")
        self.store.append("work", {
            "kind": "item", "item": ITEM, "rev": 1, "status": "open",
            "title": "Example", "body": "Description", "scope": "Accepted scope",
            "origin": ORIGIN,
        }, "host", refs=[], id=seed_id)
        transition_id = convert_work.legacy_chain_message_id(ITEM, 2, "transition")
        self.store.append("work", {
            "kind": "transition", "item": ITEM, "rev": 2, "status": "open",
            "title": "Example", "body": "Description", "scope": "Accepted scope",
            "smoke_refs": ["a" * 32],
        }, "host", refs=[seed_id], id=transition_id)
        before = self.thread()
        self.assertIsNone(before["seal_event"])
        self.assertEqual(before["item"]["rev"], 2)
        self.assertEqual(before["events"][-1][0]["author"], "host")

        with self.assertRaisesRegex(
                work_revisions.ConversionError, "unsealed archival work view"):
            work_revisions.plan_scope_revision(
                before, expected_rev=2, event_id=EVENT_ID, scope="Refined scope",
                reason="Clarified ownership", schema=SCHEMA)

        after = self.thread()
        self.assertEqual(after["item"]["rev"], 2)
        self.assertEqual(after["item"]["scope"], "Accepted scope")
        self.assertEqual(len(after["events"]), 2)

    def test_directly_sealed_host_archive_accepts_scope_append(self):
        self.store = QueueStore(Path(self.enterContext(TemporaryDirectory())), parse_queues(QUEUES))
        self.lookup = partial(self.store.message, actor="host")
        seed_body = {
            "kind": "item", "item": ITEM, "rev": 1, "status": "open",
            "title": "Example", "body": "Description", "scope": "Accepted scope",
            "origin": ORIGIN,
        }
        seed_id = convert_work.chain_message_id(ITEM, 1, "item")
        events = [{"id": seed_id, "body": seed_body, "refs": []}]
        manifest = work_view.chain_manifest(events)
        seal_body = {
            "kind": "transition", "item": ITEM, "rev": 1, "title": "Example",
            "status": "open", "reason": work_view.CHAIN_SEAL_REASON,
            "body": work_view.canonical(manifest).decode("utf-8").rstrip("\n"),
        }
        seal_id = work_view.chain_seal_id(ITEM, manifest["count"], manifest["digest"])
        self.store.append("work", seed_body, "host", refs=[], id=seed_id)
        self.store.append("work", seal_body, "host", refs=[seed_id], id=seal_id)
        before = self.thread()
        self.assertEqual(before["seal_event"], seal_id)

        plan = work_revisions.plan_scope_revision(
            before, expected_rev=1, event_id=EVENT_ID, scope="Refined scope",
            reason="Clarified ownership", schema=SCHEMA)
        self.store.append("work", actor=WORKER, **plan)
        after = self.thread()
        self.assertEqual(after["item"]["rev"], 2)
        self.assertEqual(after["item"]["scope"], "Refined scope")
        self.assertEqual(after["item"]["status"], "open")

    def test_reason_uses_shared_text_bound(self):
        thread = self.thread()
        reason = "r" * convert_work.MAX_TEXT
        plan = work_revisions.plan_scope_revision(
            thread, expected_rev=1, event_id=EVENT_ID, scope="Refined scope",
            reason=reason, schema=SCHEMA)
        self.assertEqual(plan["body"]["reason"], reason)
        with self.assertRaisesRegex(work_revisions.ConversionError, "nonblank scope and reason"):
            work_revisions.plan_scope_revision(
                thread, expected_rev=1, event_id=EVENT_ID, scope="Refined scope",
                reason=reason + "r", schema=SCHEMA)

    def test_first_scope_can_be_set_on_an_unscoped_item(self):
        self.store = QueueStore(Path(self.enterContext(TemporaryDirectory())), parse_queues(QUEUES))
        self.lookup = partial(self.store.message, actor=WORKER)
        self.store.append("work", {
            "kind": "item", "item": ITEM, "rev": 1, "status": "open",
            "title": "Example", "body": "Description", "origin": ORIGIN,
        }, WORKER, refs=[], id=SEED_ID)
        plan = work_revisions.plan_scope_revision(
            self.thread(), expected_rev=1, event_id=EVENT_ID,
            scope="Initial scope", reason="Accepted scope", schema=SCHEMA)
        self.store.append("work", actor=WORKER, **plan)
        self.assertEqual(self.thread()["item"]["scope"], "Initial scope")

    def test_stale_noop_invalid_and_incomplete_inputs_refuse(self):
        thread = self.thread()
        invalid = [
            (thread, {"expected_rev": 2}, "stale"),
            (thread, {"scope": "Accepted scope"}, "does not change"),
            (thread, {"event_id": "g" * 32}, "event id"),
            (thread, {"reason": " \n\t"}, "nonblank"),
            (thread, {"scope": " "}, "nonblank"),
            (None, {}, "complete projected thread"),
            ({"item": thread["item"], "events": []}, {}, "complete projected thread"),
        ]
        for source, changes, message in invalid:
            args = {"expected_rev": 1, "event_id": EVENT_ID, "scope": "Refined scope",
                    "reason": "Clarified ownership", "schema": SCHEMA}
            args.update(changes)
            with self.subTest(source=source, changes=changes), self.assertRaisesRegex(
                    work_revisions.ConversionError, message):
                work_revisions.plan_scope_revision(source, **args)

    def test_non_open_held_and_exhausted_items_refuse(self):
        thread = self.thread()
        for updates, message in (({"status": "blocked"}, "unheld open"),
                                 ({"holder": WORKER}, "unheld open"),
                                 ({"status": "done"}, "unheld open"),
                                 ({"rev": 256}, "no revision headroom")):
            changed = deepcopy(thread)
            changed["item"].update(updates)
            revision = changed["item"]["rev"]
            with self.subTest(updates=updates), self.assertRaisesRegex(
                    work_revisions.ConversionError, message):
                work_revisions.plan_scope_revision(
                    changed, expected_rev=revision, event_id=EVENT_ID,
                    scope="Refined scope", reason="Clarified ownership", schema=SCHEMA)

    def test_reserved_protocol_reasons_refuse_scope_revisions(self):
        thread = self.thread()
        for reason in (work_view.WAIT_RESOLUTION_REASON, work_view.CHAIN_SEAL_REASON):
            with self.subTest(reason=reason), self.assertRaisesRegex(
                    work_revisions.ConversionError, "reserved for protocol use"):
                work_revisions.plan_scope_revision(
                    thread, expected_rev=1, event_id=EVENT_ID,
                    scope="Refined scope", reason=reason, schema=SCHEMA)

    def test_event_id_cannot_reuse_a_thread_event(self):
        thread = self.thread()
        with self.assertRaisesRegex(work_revisions.ConversionError, "already occurs"):
            work_revisions.plan_scope_revision(
                thread, expected_rev=1, event_id=SEED_ID,
                scope="Refined scope", reason="Clarified ownership", schema=SCHEMA)
