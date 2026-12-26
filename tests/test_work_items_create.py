"""Direct work creation: real stores, runtime grants and offline persistence."""
import concurrent.futures
import copy
import dataclasses
from unittest.mock import patch

from support import Fixture, bind_delivery, corrupt_history_record, forget_ledger, history_message_path
from mizu.errors import ConfigError, Denied
from mizu_development.work_history import MAX_EVENT_BYTES
from mizu_development.work_queue_store import QueueWorkStore
from mizu.project import Project
from mizu.protocol import DEFINITIONS, validate
from mizu_development.creation import MAX_ORIGIN_CHARS, create_id
from mizu.runtime import (CONSULT_FORBIDDEN, DELEGATE_FORBIDDEN, WRAP_UP_OPS,
                          check_consult_role, check_delegate_role)
from mizu.storage import audit, backup, restore
from mizu_development import closed_pages, open_pages


class DirectWorkItemTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def create(self, key="stable-key", title="Self-directed work", origin=None):
        return self.store.create(idempotency_key=key, title=title, origin=origin, actor="worker")

    def test_create_held_is_one_actor_bound_revision(self):
        ctx = self.context("worker")
        args = dict(title="Start here", idempotency_key="start", take=True)
        role = ctx.role
        ctx.role = dataclasses.replace(role, capabilities=("work_items_create",))
        with self.assertRaises(Denied):
            ctx.handle("work_items_create", args)
        ctx.role = role
        result = ctx.handle("work_items_create", args)
        self.assertTrue(result["created"])
        seed = result["record"]["work_item"]
        self.assertEqual((seed["status"], seed["holder"]), ("doing", "worker"))
        view = self.store.explain(seed["id"])
        self.assertEqual(view["history"], [seed])
        self.assertEqual(view["doing_since"], seed["created_at"])
        self.store.transition(seed["id"], expected_rev=1, status="open", actor="worker")
        self.assertEqual(ctx.handle("work_items_create", args), {**result, "created": False})
        with self.assertRaisesRegex(Denied, "Conflicting"):
            ctx.handle("work_items_create", {**args, "take": False})
        self.assertEqual(self.store.explain(seed["id"])["history_total"], 2)

    def test_concurrent_retry_and_actor_scoped_key(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.create(), range(4)))
        self.assertEqual(sum(r["created"] for r in results), 1)
        self.assertTrue(all(r["record"] == results[0]["record"] for r in results))
        other = self.store.create(idempotency_key="stable-key", title="Self-directed work", actor="other")
        self.assertNotEqual(other["record"]["work_item"]["id"], results[0]["record"]["work_item"]["id"])

    def test_invalid_requests_and_missing_origins_fail_closed(self):
        for origin in ("", "   ", "bad\x00origin", "x" * (MAX_ORIGIN_CHARS + 1),
                       {}, {"rev": 1}, {"insight_id": "missing", "rev": 1},
                       {"work_item_id": "wi_" + "f" * 32, "rev": 1}):
            with self.subTest(origin=origin), self.assertRaises(Denied):
                self.create(origin=origin)
        for key, title in (("", "Title"), ("k" * 129, "Title"), ("key", ""), ("key", "t" * 201)):
            with self.assertRaises(Denied):
                self.create(key, title)
        self.assertEqual(self.store.page_open()["total"], 0)
        # A parent id is now just an opaque string reference, not a lookup.
        parent = create_id("worker", "parent-key")
        item = self.create("child-key", origin=parent)["record"]["work_item"]
        self.assertEqual(item["origin"], parent)

    def test_title_length_edges_fit_the_seed_format(self):
        for key, title in (("short-title", "x"), ("maximum-title", "t" * 200)):
            with self.subTest(length=len(title)):
                item = self.create(key, title)["record"]["work_item"]
                self.assertEqual(item["title"], title)

    def test_terminal_delivery_routes_by_creator_and_treats_origin_as_opaque(self):
        message = self.create("message", origin="message:proposal")["record"]["work_item"]
        parent = self.create("parent")["record"]["work_item"]
        split = self.create("split", origin=parent["id"])["record"]["work_item"]
        ids = {item["id"] for item in (message, parent, split)}
        for item in (message, parent, split):
            self.store.transition(item["id"], expected_rev=1, status="dropped", reason="Closed", actor="worker")
        # The closed page is the authoritative inventory: every terminal head
        # is listed regardless of role, and an origin string, even one naming
        # another item, never hides a record. Creator routing now lives in
        # work-notice queue declarations (see test_work_item_events.py).
        closed = closed_pages.page_readonly(self.store, limit=10)
        self.assertEqual(closed["total"], 3)
        self.assertEqual({r["id"] for r in closed["items"]}, ids)
        self.assertEqual({r["actor"] for r in closed["items"]}, {"worker"})

    def test_backup_restore_preserves_seeds_history_and_replay_keys(self):
        first = self.create()
        item_id = first["record"]["work_item"]["id"]
        self.store.transition(item_id, expected_rev=1, status="dropped", reason="Closed", actor="worker")
        self.project.set_control(paused=True)
        archive = self.root / "backup.tar.gz"
        backup(self.project, archive)
        restore(self.config, "restored", archive)
        restored = Project(self.config, "restored")
        replay = restored.work_items.create(idempotency_key="stable-key", title="Self-directed work", actor="worker")
        self.assertEqual(replay, {"record": first["record"], "created": False})
        self.assertEqual(restored.work_items.get(item_id)["status"], "dropped")
        self.assertEqual(closed_pages.page_readonly(restored.work_items, limit=10)["total"], 1)

    def test_direct_done_evidence_protects_snapshot_in_storage_audit(self):
        item = self.create()["record"]["work_item"]
        captured = self.project.snapshots.capture_files(self.project.workspace)
        snapshot = self.project.snapshots.create(captured, goal="Goal", state="State", run="run",
                    outcome="done", summary="Verified", verification={"passed": True, "run": "run",
                    "code_digest": captured["code_digest"]})
        self.project.snapshots.publish(snapshot)
        bind_delivery(self.project, item["id"], snapshot["id"])
        done = self.store.transition(item["id"], expected_rev=3, status="done", actor="worker", snapshot_id=snapshot["id"])
        self.assertEqual(self.store.get(item["id"]), done)
        report = audit(self.project)
        self.assertEqual(report["work_item_events_skipped"], 0)
        self.assertGreaterEqual(report["references"]["work_item_snapshots"], 1)

    def test_uncertain_post_commit_response_returns_same_seed(self):
        publish = QueueWorkStore._append_history
        def commit_then_fail(*args):
            publish(self.project.work_items, *args)
            raise OSError("Simulated lost response")
        with patch.object(self.project.work_items, "_append_history", side_effect=commit_then_fail):
            with self.assertRaises(OSError):
                self.create()
        replay = self.create()
        self.assertFalse(replay["created"])
        self.assertEqual(self.store.page_open()["total"], 1)

    def test_interrupted_seed_publication_recovers_once(self):
        intent = self.project.root / "queues/intent.json"
        with patch("mizu.kernel.QueueStore._publish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.create()
        self.assertTrue(intent.exists())
        replay = self.create()
        self.assertFalse(replay["created"])
        self.assertFalse(intent.exists())
        seed = replay["record"]["work_item"]
        self.assertEqual(self.store.get(seed["id"]), seed)
        self.assertEqual(self.store.page_open()["total"], 1)

    def test_preintent_failure_does_not_invent_work(self):
        with patch("mizu.kernel.QueueStore._prepare_publish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.create()
        forget_ledger(self.project.root)
        self.assertEqual(open_pages.page(self.store, cursor=None, limit=25, readonly=True)["total"], 0)
        self.assertEqual(self.store.page_open()["total"], 0)
        self.assertTrue(self.create()["created"])

    def test_malformed_creation_and_history_records_fail_closed(self):
        record = self.create()["record"]
        item_id = record["work_item"]["id"]
        mutations = []
        for key, value in (("actor", "other"), ("idempotency_key", "conflict"), ("kind", "unknown")):
            changed = copy.deepcopy(record)
            changed[key] = value
            mutations.append(changed)
        changed = copy.deepcopy(record)
        changed["work_item"]["origin"] = "bad\x00origin"
        mutations.append(changed)
        changed = copy.deepcopy(record)
        changed["requested_smoke_refs"] = None
        mutations.append(changed)
        for changed in mutations:
            corrupt_history_record(self.project, item_id, 1, record=changed)
            for read in (lambda: self.store.get(item_id), self.store.page_open,
                         lambda: closed_pages.page_readonly(self.store), lambda: self.create()):
                with self.subTest(changed=changed), self.assertRaises(Denied):
                    read()
        corrupt_history_record(self.project, item_id, 1, record={**record, "x": "x" * MAX_EVENT_BYTES})
        with self.assertRaises(Denied):
            self.store.get(item_id)
        corrupt_history_record(self.project, item_id, 1, record=record)
        doing = self.store.transition(item_id, expected_rev=1, status="doing", actor="worker")
        doing["origin"] = {"work_item_id": "wi_" + "f" * 32, "rev": 1}
        corrupt_history_record(self.project, item_id, 2, record=doing)
        with self.assertRaises(Denied):
            self.store.get(item_id)

    def test_unsafe_direct_seed_paths_and_records_fail_closed(self):
        item_id = self.create()["record"]["work_item"]["id"]
        path = history_message_path(self.project, item_id, 1)
        target = self.project.root / "copy.json"
        path.rename(target)
        try:
            path.symlink_to(target)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"Symlinks unavailable: {exc}")
        forget_ledger(self.project.root)
        for call in (lambda: self.store.get(item_id), self.store.page_open, self.create):
            with self.assertRaises(Denied):
                call()

    def test_runtime_schema_grant_actor_and_child_exclusions(self):
        from mizu.config import CAPABILITIES
        operation = "work_items_create"
        args = {"idempotency_key": "runtime-key", "title": "Runtime work"}
        schema = DEFINITIONS[operation][1]
        self.assertIn(operation, CAPABILITIES)
        self.assertNotIn(operation, WRAP_UP_OPS)
        for name, role in self.config.roles.items():
            self.assertEqual(operation in role.capabilities, name == "worker")
        for changes in ({"actor": "model"}, {"idempotency_key": ""}, {"idempotency_key": "k" * 129},
                        {"title": "t" * 201}, {"origin": "   "}):
            with self.assertRaises(Denied):
                validate({**args, **changes}, schema)
        ctx = self.context("worker")
        with self.assertRaises(Denied):
            ctx.handle(operation, {**args, "actor": "model"})
        result = ctx.handle(operation, args)
        self.assertEqual(result["record"]["actor"], "worker")
        self.assertTrue(ctx.progress_tool)
        ctx.progress_tool = False
        self.assertFalse(ctx.handle(operation, args)["created"])
        self.assertFalse(ctx.progress_tool)
        ctx.role = dataclasses.replace(ctx.role, capabilities=tuple(c for c in ctx.role.capabilities if c != operation))
        with self.assertRaisesRegex(Denied, "no capability"):
            ctx.handle(operation, args)
        self.assertIn(operation, CONSULT_FORBIDDEN)
        self.assertIn(operation, DELEGATE_FORBIDDEN)
        for check, name in ((check_consult_role, "consult"), (check_delegate_role, "searcher")):
            role = dataclasses.replace(self.config.roles[name], capabilities=("files", "read", "finish", operation))
            with self.assertRaises(ConfigError):
                check(name, role)

    def test_source_refs_are_bounded_seed_data_and_releasable(self):
        address = "a" * 32 + ":" + "b" * 64
        created = self.store.create(idempotency_key="source-ref", title="Source work",
                                    actor="worker", source_refs=[address])
        seed = created["record"]["work_item"]
        self.assertEqual(seed["source_refs"], [address])
        self.assertFalse(self.store.create(idempotency_key="source-ref", title="Source work",
                                           actor="worker", source_refs=[address])["created"])
        with self.assertRaises(Denied):
            self.store.create(idempotency_key="bad-source-ref", title="Source work",
                              actor="worker", source_refs=["bad"])
        released = self.store.transition(seed["id"], expected_rev=1, status="open",
                                         actor="worker", source_refs=[])
        self.assertEqual(released["source_refs"], [])
        self.assertEqual(self.store.explain(seed["id"])["history"][-1]["source_refs"], [])

    def test_origin_schema_rejects_malformed_at_protocol(self):
        schema = DEFINITIONS["work_items_create"][1]
        base = {"idempotency_key": "origin-key", "title": "Origin work"}
        parent = "wi_" + "a" * 32
        validate(dict(base), schema)
        # An origin is opaque text at the protocol: a message id and a parent
        # work-item id are both valid, with no reference shape to interpret.
        for origin in ("message:proposal", parent, "x" * MAX_ORIGIN_CHARS):
            with self.subTest(origin=origin):
                validate({**base, "origin": origin}, schema)
        for origin in ({"rev": 1}, {}, {"insight_id": "proposal", "rev": 1},
                       {"work_item_id": parent, "rev": 1}, "", "   ",
                       "bad\x00origin", "x" * (MAX_ORIGIN_CHARS + 1), 1):
            with self.subTest(origin=origin), self.assertRaises(Denied):
                validate({**base, "origin": origin}, schema)
