"""Stored work history mixes optional typed fields and full records."""
from dataclasses import replace
import json

import support
from mizu.errors import Denied, LimitExceeded
from mizu.fs import PREVIEW_BYTES, canonical
from mizu.work_items import (HISTORY_QUEUE, WorkItems, _HISTORY_DECL, _HISTORY_MAX_DECL,
                             _history_decl, history_inventory)
from mizu_development import history_fields
from mizu_development.work_queue_store import QueueWorkStore


class LiftTests(support.Fixture):
    def reopen(self, declaration):
        root = self.project.root
        return WorkItems(root, self.project.snapshots, queues={HISTORY_QUEUE: declaration})

    def test_mixed_history_reopen_and_rebuild(self):
        bare = self.reopen(_HISTORY_DECL)
        actor = "a" * 63
        seed = bare.create(idempotency_key="mixed", title="Mixed", actor=actor)["record"]
        item = seed["work_item"]["id"]
        doing = bare.transition(item, expected_rev=1, status="doing", actor=actor)
        before = support.history_message_path(self.project, item, 2).read_bytes()
        self.assertNotIn("status", json.loads(before)["body"])

        store = self.reopen(_HISTORY_MAX_DECL)
        view = QueueWorkStore(self.project, store)
        self.assertEqual(store.get(item), doing)
        opened = store.transition(item, expected_rev=2, status="open", actor=actor, reason="pause")
        self.assertEqual(support.history_message_path(self.project, item, 2).read_bytes(), before)
        body = support.history_message(self.project, item, 3)["body"]
        self.assertEqual((body["status"], body["actor"]), ("open", actor))
        self.assertFalse({"status", "actor"} & json.loads(body["record"]).keys())
        self.assertEqual(store._history_record(item, 3), opened)
        self.assertTrue(view.audit()["consistent"])

        # The shipped decoder knows status but not actor. Even a clean, warm
        # current-state read must revalidate the history before serving it.
        with self.assertRaisesRegex(Denied, "Undeclared fields"):
            self.reopen(_HISTORY_DECL).current(item)
        narrow = self.reopen(self.project.work_items.queues[HISTORY_QUEUE])
        with self.assertRaisesRegex(Denied, "Undeclared fields.*actor"):
            narrow.get(item)
        support.forget_work_view(store.root)
        self.assertTrue(view.audit()["consistent"])
        with self.assertRaises(LimitExceeded):
            history_inventory(store.root, store.queues, name_limit=2)

    def test_shipped_body_rejects_corruption_and_oversized_reconstruction(self):
        store = self.project.work_items
        seed = store.create(idempotency_key="lift", title="Lift", actor="worker")["record"]
        item = seed["work_item"]["id"]
        self.assertNotIn("status", support.history_message(self.project, item, 1)["body"])
        event = store.transition(item, expected_rev=1, status="doing", actor="worker")
        body = support.history_message(self.project, item, 2)["body"]
        self.assertEqual(body["status"], "doing")
        self.assertEqual(store._history_record(item, 2), event)
        padding = canonical({"pad": "x" * (PREVIEW_BYTES - len(canonical({"pad": ""})))})
        for change in ({"status": None}, {"status": "bogus"}, {"actor": "worker"},
                       {"record": canonical(event).decode()}, {"record": padding.decode()}):
            with self.subTest(field=next(iter(change))):
                support.corrupt_history_body(self.project, item, 2, lambda _: {**body, **change})
                with self.assertRaises(Denied):
                    store._history_record(item, 2)

    def test_projection_preserves_null_and_nested_fields(self):
        event = {"status": None, "completion_policy": "holder_attestation_v1", "nested": {"actor": "a"}}
        stripped, values = history_fields.split(event, _HISTORY_MAX_DECL.fields)
        self.assertEqual(values, {"completion_policy": event["completion_policy"]})
        self.assertEqual(history_fields.join(stripped, values), event)

    def test_only_exact_optional_additions(self):
        decl = _HISTORY_MAX_DECL
        fields = decl.fields
        for change in ({"write": ("worker",)}, {"retain_days": 1}, {"retain_last": 1},
                       {"remove": ("operator",)}, {"replace": ("author",)}, {"expire_unread": True},
                       {"query_indexes": ("status",)},
                       {"fields": history_fields.SUPPORTED}, {"fields": {**fields, "other": fields["actor"]}},
                       {"fields": {**fields, "status": replace(fields["status"], required=True)}},
                       {"fields": {**fields, "actor": replace(fields["actor"], max=64)}},
                       {"fields": {**fields, "ordinal": replace(fields["ordinal"], min=0)}}):
            with self.subTest(change=change), self.assertRaises(Denied):
                _history_decl({HISTORY_QUEUE: replace(decl, **change)})
