"""Work actions in process and through host driver_call.

The OS process protocol, isolation and byte bounds of the installed driver
are covered by their own end-to-end tests; here the host-side driver_call
path runs the action's code in this process.
"""
from contextlib import nullcontext
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
from unittest.mock import patch

DEV = Path(__file__).resolve().parents[1]
ROOT = DEV.parents[1]
with patch.object(sys, "path", [str(ROOT / "tests"), str(DEV), *sys.path]):
    from support import DevelopmentWorkFixture
    from test_host_records import DECLARATION, KIND
    from mizu_development import work_records
    import work_retained
    from mizu_development import work_action
    from mizu_development import work_catalog
    from mizu_development import work_open_requests
    import migrate_work_open_results as migration
    from work_publication_pulse import publication_pulse
    from mizu_development import work_ready
    from mizu_development import work_replay, work_view
    from mizu_development import work_writer

from mizu import acceptance, host_records, proposal_waits, vcs, work_items
from mizu.fs import canonical, digest, now, write_json
from mizu.config import load
from mizu.distribution import public_source_identity
from mizu.errors import Busy, Denied
from mizu.publication import Publication, ReceiptKeyObservation
from mizu.kernel.queue_query import query_queue
from mizu.project import Project
from mizu.protocol import tool_definitions, validate
from mizu.smoke_refs import project_record_lock

CREATE = dict(action="create", title="Test", idempotency_key="one")
CREATE_FIELDS = frozenset({"action", "item", "title", "idempotency_key",
                           "description", "origin", "scope", "smoke_refs"})


class WorkAction(DevelopmentWorkFixture):
    #: Tests that observe the OS process itself keep the real driver process.
    REAL_DRIVER = frozenset({"test_driver_envelope"})

    def setUp(self):
        super().setUp()
        if self._testMethodName in self.REAL_DRIVER:
            return
        from mizu.process import Result
        import mizu.kernel.drivers as drivers
        real_run = drivers.run

        def run(argv, **bounds):
            if not any(str(part).endswith("work_action.py") for part in argv):
                return real_run(argv, **bounds)
            try:
                result = work_action.main(json.loads(bounds.get("input_data", b"").decode("utf-8")))
                return Result(0, work_writer.canonical(result).decode(), "", "exited", 0.0)
            except work_action.AdmissionPending as exc:
                return Result(1, "", str(exc), "exited", 0.0)
            except Exception:
                return Result(1, "", "Work action failed; inspect the exact queue thread before retrying",
                              "exited", 0.0)

        patcher = patch.object(drivers, "run", run)
        patcher.start()
        self.addCleanup(patcher.stop)

    def extend_config(self, text):
        text = super().extend_config(text)
        policy = (DEV / "queues.toml").read_text()
        return text + policy[policy.index("[queues.work_catalog]"):
                             policy.index("[queues.work_lineage]")]

    def catalog(self):
        return work_catalog.project_catalog(
            lambda args: query_queue(self.project.kernel_queues, actor="role:worker", **args),
            work_records.declaration(), snapshot_lookup=self.project.snapshots.binding,
            message_lookup=work_action.catalog_lookup(self.project.kernel_queues), include_tail_event=True)

    def test_marked_installed_writer(self):
        import datetime as dt

        from mizu import smoke_retention as gc

        write_json(self.project.root / "smoke-ownership.json", {"version": 1, "provider": "catalog"})
        self.install()
        with self.assertRaises(Denied):
            self.call(**CREATE)
        self.lock_work_queue()
        item_key, wait_key = "a" * 32, "b" * 32
        item_pair = Path(self.smoke_pair(item_key))
        wait_pair = Path(self.smoke_pair(wait_key))
        seed = self.create(via_call=True, smoke_refs=[item_key])
        self.assertEqual(self.messages()[0]["id"], seed["event"])
        item = seed["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        wait = self.apply(action="wait", item=item, expected_rev=2,
                          wait_smoke_refs=[wait_key], code_change=True)
        providers = {"catalog": work_retained.smoke_owner_provider(self.config, pages=1)}
        moment = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=32)

        def sweep(pinned, retired):
            result = gc.run(self.config.data, apply=True, moment=moment, providers=providers)
            self.assertTrue(result["complete"])
            self.assertCountEqual(result["pinned"], pinned)
            self.assertCountEqual(result["retired"], retired)
            self.assertEqual(item_pair.exists(), item_key in pinned)
            self.assertEqual(wait_pair.exists(), wait_key in pinned)

        sweep([item_key, wait_key], [])
        self.apply(action="open", item=item, expected_rev=2, expected_event=wait["event"])
        sweep([item_key], [wait_key])
        self.apply(action="dropped", item=item, expected_rev=3, reason="obsolete")
        sweep([], [item_key])

    def test_active_discovery(self):
        self.install()
        seed = self.create()
        item = seed["item"]
        catalog = self.catalog()
        self.assertEqual([row["tail_event"] for row in catalog["active"]], [seed["event"]])
        ready = work_ready.project_ready(catalog, role="role:worker", capacity_limit=1)
        self.assertEqual([row["id"] for row in ready["items"]], [item])
        self.apply(action="doing", item=item, expected_rev=1)
        wait = self.call(action="wait", item=item, expected_rev=2, wait_smoke_refs=[],
                         code_change=True)
        catalog = self.catalog()
        held, = catalog["active"]
        self.assertEqual(held["tail_event"], wait["event"])
        self.assertEqual(held["view"]["wait"]["kind"], "code_change")
        self.assertEqual(held["view"]["wait"]["smoke_refs"], [])
        snapshot = self.project.snapshots.get()
        due = work_ready.project_ready(
            catalog, role="role:worker", capacity_limit=1,
            current_snapshot_id=snapshot["id"],
            snapshot_lookup=lambda key: {"id": snapshot["id"], "code_digest": "f" * 64})
        self.assertEqual(due["items"][0]["wait"], held["view"]["wait"])
        self.apply(action="open", item=item, expected_rev=2, expected_event=wait["event"])
        self.call(action="dropped", item=item, expected_rev=3, reason="obsolete")
        self.assertEqual(self.create(), seed)
        with patch.object(work_catalog, "project_thread", wraps=work_catalog.project_thread) as replay:
            for action in ("discover", "ready"):
                self.assertEqual(self.apply(action=action)["rows"], [])
            replay.assert_not_called()
            closed = self.catalog()
            replay.assert_called_once()
        self.assertEqual((closed["active"], closed["stale"], closed["incomplete"]), ([], [], []))

    def test_byte_split_thread_through_retirement(self):
        # Keep real catalog evidence but scale byte-limited work pages down
        # to one small event each instead of storing a multi-MiB history.
        item = self.apply(**CREATE)["item"]
        seed, = self.messages()
        pages = {}
        limit = work_replay.MAX_REVISIONS
        for seq in range(1, limit + 2):
            rev = min(seq, limit)
            if seq == 1:
                body = seed["body"]
            elif seq > limit:
                body = dict(item=item, title="Test", rev=rev, kind="completion",
                            status="dropped", reason="retired")
            else:
                body = dict(item=item, title="Test", rev=rev, kind="transition", status="open",
                            delivery_schema=1, delivery="null\n")
                if rev % 2 == 0:
                    body.update(status="doing", holder="role:worker")
            event = work_writer._message_id(item, rev, body["kind"])
            row = dict(seq=seq, queue="work", id=event, author="role:worker", at=seed["at"],
                       removed=False, message=dict(body=body, refs=[previous] if seq > 1 else []))
            previous = event
            pages[None if seq > limit else str(seq)] = dict(
                rows=[row], view_at=seed["at"], next=str(seq - 1) if seq > 1 else None,
                pending=seq > 1, more=None if seq > 1 else False)

        def query(store, **args):
            if args["queue"] == "work":
                return pages[args.get("cursor")]
            return query_queue(store, **args)

        direct, = work_view.project_query_pages(reversed(pages.items()), item, work_records.declaration())
        with patch.object(work_action, "query_queue", query):
            read = self.apply(action="read", item=item)
        catalog = work_catalog.project_catalog(lambda args: query(
            self.project.kernel_queues, actor="role:worker", **args), work_records.declaration(),
            message_lookup=work_action.catalog_lookup(self.project.kernel_queues))
        stale, = catalog["stale"]
        self.assertEqual(stale["view"], direct)
        self.assertEqual((read["status"], read["event"]), ("dropped", stale["completion_event"]))

    def test_active_pages_replay_once(self):
        self.install(slots=2)
        items = [self.apply(**dict(CREATE, idempotency_key=str(i)))["item"] for i in range(8)]
        for action in ("discover", "ready"):
            with self.subTest(action=action), patch.object(
                    work_catalog, "project_thread", wraps=work_catalog.project_thread) as replay:
                page = self.apply(action=action, limit=2)
                cursor = page["next_cursor"]
                self.assertEqual(replay.call_count, len(items))
                seen = list(page["rows"])
                while "next_cursor" in page:
                    page = self.apply(action=action, limit=2, cursor=page["next_cursor"])
                    self.assertEqual(len(page["rows"]), 2)
                    self.assertEqual(replay.call_count, len(items))
                    seen.extend(page["rows"])
                self.assertCountEqual([row["item"] for row in seen], items)
        # Removal mutates an existing sequence without advancing its head.
        candidate = work_catalog.catalog_id(items[0], work_writer._message_id(items[0]))
        self.project.kernel_queues.remove(candidate, work_catalog.WORKER)
        with self.assertRaises(ValueError):
            self.apply(action="ready", cursor=cursor)

    def test_projection_continuation(self):
        self.install(slots=2)
        item, *_ = [self.apply(**dict(CREATE, idempotency_key=str(i)))["item"] for i in range(3)]
        root = self.project.kernel_queues.root
        cursor = self.apply(action="discover", limit=1)["next_cursor"]
        request = dict(action="discover", cursor=cursor)
        intent = root / "queues" / "intent.json"
        intent.touch()
        with self.assertRaises(Busy):
            self.apply(**request)
        intent.unlink()
        expected = self.apply(**request)
        with (root / "work-discover.page").open("r+b") as f:
            f.seek(-1, 2)
            f.write(b"!")
        with patch.object(work_catalog, "project_catalog", wraps=work_catalog.project_catalog) as replay:
            self.assertEqual(self.apply(**request, limit=1)["rows"], expected["rows"][:1])
            replay.assert_not_called()  # The damaged last slot is outside this page.
            self.assertEqual(self.apply(**request), expected)
            replay.assert_called_once()
        self.apply(action="doing", item=item, expected_rev=1)
        self.assertEqual(self.apply(**request), expected)  # New history, same visible projection.
        self.apply(action="wait", item=item, expected_rev=2, code_change=True)
        self.assertEqual(self.apply(**request, limit=1)["rows"], expected["rows"][:1])
        with patch.object(work_catalog, "project_catalog", side_effect=AssertionError):
            self.assertEqual(self.apply(**request), expected)  # Discovery does not evaluate waits.
        cursor = self.apply(action="ready", limit=1)["next_cursor"]
        self.assertIsNotNone(cursor)
        (self.project.workspace / "app.py").write_text("VALUE = 3\n")
        snapshots = self.project.snapshots
        changed = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                   state="", run="next", outcome="wait", summary="Next",
                                   verification=None)
        snapshots.publish(changed)
        with self.assertRaises(ValueError):
            self.apply(action="ready", cursor=cursor)

    def test_ready_pages(self):
        self.install()
        a, b = (self.apply(**dict(CREATE, idempotency_key=k))["item"] for k in ("a", "b"))
        first = self.call(action="ready", limit=1)
        self.assertFalse(first["source_coverage_proved"])
        self.assertTrue(first["coverage_complete"])
        cursor = first["next_cursor"]
        last = self.call(action="ready", cursor=cursor)
        self.assertCountEqual(first["rows"] + last["rows"],
                              [dict(item=i, kind="ready", status="open") for i in (a, b)])
        for request in (dict(action="discover", cursor=cursor), dict(action="ready", item=a)):
            with self.assertRaises(Denied):
                self.call(**request)
        self.apply(action="doing", item=a, expected_rev=1)
        with self.assertRaises(Denied):
            self.call(action="ready", cursor=cursor)
        self.assertEqual(self.call(action="ready")["rows"], [dict(item=a, kind="ready", status="doing")])
        self.apply(action="dropped", item=b, expected_rev=1, reason="obsolete")
        self.apply(action="wait", item=a, expected_rev=2, code_change=True)
        (self.project.workspace / "app.py").write_text("VALUE = 3\n")
        snapshots = self.project.snapshots
        changed = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                   state="", run="next", outcome="wait", summary="Next",
                                   verification=None)
        snapshots.publish(changed)
        self.assertEqual(self.call(action="ready")["rows"], [dict(item=a, kind="due", status="doing")])

    def test_admission_checkpoints_only_committed_changes(self):
        store = self.project.kernel_queues
        schema = work_records.declaration()
        ids = [work_writer.append_seed(store, schema, actor="worker", idempotency_key=k,
                                       title=k)["item"]["id"] for k in "abcde"]
        policy = dict(work_action.work_policy(), admission_rows=3)
        checkpoint = store.root / "work-admission.json"
        claim = dict(action="doing", item=ids[0], expected_rev=1)
        with patch.object(work_action, "work_policy", return_value=policy), patch.object(
                work_view, "_changes_replay_one", wraps=work_view._changes_replay_one) as replay:
            with self.assertRaisesRegex(Denied, "catching up"):
                self.apply(**claim)
            # Another writer commits after the pinned head, before resumption.
            work_writer.append_seed(store, schema, actor="worker", idempotency_key="f", title="f")
            with self.assertRaisesRegex(Denied, "catching up"):
                self.apply(**claim)
            with patch.object(work_writer, "append_transition", side_effect=InterruptedError), \
                    self.assertRaises(InterruptedError):
                self.apply(**claim)
            self.assertEqual(replay.call_count, 6)
            self.assertEqual(self.apply(**claim)["status"], "doing")
            self.assertEqual(replay.call_count, 6)
            for previous, item in zip(ids, ids[1:]):
                self.apply(action="open", item=previous, expected_rev=2)
                replay.reset_mock()
                self.apply(action="doing", item=item, expected_rev=1)
                self.assertEqual([call.args[0] for call in replay.call_args_list], [previous])
            with self.assertRaisesRegex(Denied, "slots full"):
                self.apply(action="doing", item=ids[0], expected_rev=3)
            saved = json.loads(checkpoint.read_bytes())
            self.assertEqual(saved["holders"], ids[-1:])
            write_json(checkpoint, dict(saved, holders=[]))
            with self.assertRaisesRegex(Denied, "Invalid work checkpoint"):
                self.apply(action="doing", item=ids[0], expected_rev=3)

    def test_admission_includes_uncatalogued_holder(self):
        self.install(slots=1)
        store = self.project.kernel_queues
        schema = work_records.declaration()
        hidden = work_writer.append_seed(store, schema, actor="worker", idempotency_key="hidden", title="Hidden")
        item = hidden["item"]["id"]
        self.apply(action="doing", item=item, expected_rev=1)
        wait = dict(item=item, expected_rev=2, code_change=True)
        held = self.apply(action="wait", **wait)
        other = self.apply(**CREATE)["item"]
        claim = dict(action="doing", item=other, expected_rev=1)
        self.assertEqual(self.call(action="ready")["capacity_in_use"], 0)
        before = self.messages()
        with self.assertRaises(Denied):
            self.call(**claim)
        self.assertEqual(before, self.messages())
        self.assertEqual(self.apply(action="wait", **wait), held)
        self.apply(action="doing", item=item, expected_rev=2, expected_event=held["event"])
        self.apply(action="blocked", **dict(wait, expected_rev=3))
        self.assertEqual(self.call(**claim)["status"], "doing")
        with self.assertRaisesRegex(Denied, "slots full"):
            self.apply(action="doing", item=item, expected_rev=4)

    def test_admission_requires_complete_source_but_release_does_not(self):
        self.install()
        a, b, c = (self.apply(**dict(CREATE, idempotency_key=k)) for k in "abc")
        self.apply(action="doing", item=a["item"], expected_rev=1)
        claim = dict(action="doing", item=b["item"], expected_rev=1)
        with self.assertRaisesRegex(Denied, "slots full"):
            self.apply(**claim)
        self.project.kernel_queues.remove(c["event"], "host")
        self.apply(action="doing", item=a["item"], expected_rev=2, scope="changed", reason="clarify")
        self.apply(action="open", item=a["item"], expected_rev=3)
        with self.assertRaises(Denied):
            self.call(**claim)

    def test_discover_pages(self):
        self.install()
        store = self.project.kernel_queues
        live = self.apply(**CREATE)
        stale = self.apply(**dict(CREATE, idempotency_key="closed"))
        with patch.object(store, "remove", side_effect=InterruptedError), self.assertRaises(InterruptedError):
            self.apply(action="dropped", item=stale["item"], expected_rev=1, reason="obsolete")
        gap = dict(CREATE, idempotency_key="gap")
        with patch.object(work_catalog, "recover_activation", side_effect=InterruptedError), \
                self.assertRaises(InterruptedError):
            self.apply(**gap)
        before = self.messages()
        delivery = store._delivery("work", before[0]["seq"], "role:worker")
        advisory = self.call(action="ready")
        self.assertEqual((advisory["coverage_complete"], advisory["gap_count"], advisory["rows"]), (False, 1, []))
        first = self.call(action="discover", limit=1)
        cursor = first.pop("next_cursor")
        self.assertEqual(first, dict(scope="catalog_only", stale_count=1, gap_count=1,
                                     rows=[dict(item=live["item"], kind="active")]))
        last = self.call(action="discover", cursor=cursor)
        self.assertEqual(self.messages(), before)
        self.assertEqual(store._delivery("work", before[0]["seq"], "role:worker"), delivery)
        item = last["rows"][-1]["item"]
        candidate = work_catalog.catalog_id(item, work_writer._message_id(item))
        lookup = work_action.catalog_lookup(store)

        def retained(key):
            if key == candidate:
                return dict(queue=work_catalog.QUEUE, id=key, seq=3,
                            removed=dict(id=key, by=work_catalog.WORKER, at=now()))
            return lookup(key)

        with patch.object(work_action, "catalog_lookup", return_value=retained), \
                self.assertRaisesRegex(work_records.ConversionError, "pending activation conflicts"):
            self.apply(action="discover")
        recovered = self.apply(**gap)
        self.assertEqual(last, dict(first, rows=[dict(item=stale["item"], kind="stale"),
                                                dict(item=recovered["item"], kind="incomplete",
                                                     reason="missing_candidate")]))
        with self.assertRaises(Denied):
            self.call(action="discover", cursor=cursor)
        text = self.file.read_text()
        start = text.index("[queues.work_catalog_retirements]")
        self.file.write_text(text[:start] + text[start:].replace(
            'read = ["role:*", "operator", "host"]', 'read = ["host"]', 1))
        load(self.file)
        with self.assertRaises(Denied):
            self.call(action="discover")
        with self.assertRaises(Denied):
            self.call(action="ready")

    def test_selective_create_retry(self):
        seed = self.apply(**CREATE)
        self.assertEqual([entry["item"] for entry in self.catalog()["active"]], [seed["item"]])
        other = dict(CREATE, idempotency_key="other")
        with patch.object(work_catalog, "recover_activation", side_effect=InterruptedError), \
                self.assertRaises(InterruptedError):
            self.apply(**other)
        self.assertEqual(self.apply(**CREATE)["event"], seed["event"])
        view = self.catalog()
        self.assertEqual([entry["item"] for entry in view["active"]], [seed["item"]])
        self.assertTrue(view["coverage_incomplete"])
        self.apply(**other)
        self.assertEqual(len(self.catalog()["active"]), 2)

    def test_interrupted_activation_and_retirement(self):
        store = self.project.kernel_queues
        append = store.append
        # Use smaller chunks to exercise split writes and split cleanup with
        # a seed that fits the installed action's request bounds.
        with patch.object(work_catalog, "CHUNK_CHARS", 256):
            def interrupt(**kwargs):
                row = append(**kwargs)
                raise InterruptedError(row["id"])

            with patch.object(store, "append", interrupt), self.assertRaises(InterruptedError):
                self.apply(**CREATE)
            with self.assertRaises(work_records.ConversionError):
                self.apply(**dict(CREATE, title="changed"))
            self.assertFalse(self.messages())
            self.assertTrue(self.catalog()["coverage_incomplete"])
            remove = store.remove

            def after_first(*args):
                remove(*args)
                raise InterruptedError

            with patch.object(store, "remove", after_first), self.assertRaises(InterruptedError):
                self.apply(**CREATE)
            committed, = self.messages()
            with self.assertRaises(Denied):
                self.apply(**dict(CREATE, title="changed"))
            seed = self.apply(**CREATE)
            self.assertEqual(seed["event"], committed["id"])
            self.assertEqual(self.messages(), [committed])
            chunks = store.read(work_catalog.ACTIVATIONS_QUEUE, "host", cursor=0)["messages"]
            self.assertGreater(len(chunks), 1)
            self.assertTrue(all(row["removed"]["by"] == "role:worker" for row in chunks))
        drop = dict(action="dropped", item=seed["item"], expected_rev=1, reason="obsolete")
        with patch.object(store, "remove", side_effect=InterruptedError), self.assertRaises(InterruptedError):
            self.apply(**drop)
        self.assertEqual(self.catalog()["stale"][0]["completion_event"], self.messages()[-1]["id"])
        with self.assertRaises(ValueError):
            self.apply(**dict(drop, reason="changed"))
        self.apply(**drop)
        self.assertFalse(self.catalog()["stale"])
        self.assertEqual(len(store.read(work_catalog.RETIREMENTS_QUEUE, "host", cursor=0)["messages"]), 1)

    def install(self, *, slots=None):
        if slots is not None:
            limit = self.file.parent / "policies" / "work_limit.toml"
            limit.write_text(f"max_doing = {slots}\n", encoding="utf-8")
            old = 'policy = ["policies/shared.md", "policies/worker.md"]'
            new = old.replace('"]', '", "policies/work_limit.toml"]')
            text = self.file.read_text(encoding="utf-8")
            assert old in text
            self.file.write_text(text.replace(old, new, 1), encoding="utf-8")
        install = self.install_work_action()
        self.open_work_driver()
        return install

    def test_work_limit_policy(self):
        self.install(slots=101)
        self.assertEqual(work_action.capacity_limit(self.config, "worker"), 101)
        ready = self.call(action="ready")
        self.assertEqual((ready["capacity_limit"], ready["capacity_in_use"]), (101, 0))
        limit = self.file.parent / "policies" / "work_limit.toml"
        for bad in ("max_doing = true\n", "max_doing = 0\n", "max_doing = -1\n",
                    "max_doing = 1.5\n", 'max_doing = "1"\n', "other = 1\n",
                    "max_doing = 1\nextra = 1\n", "max_doing = 1\nmax_doing = 2\n",
                    "not toml [[[\n", "", "# only a comment\n"):
            with self.subTest(bad=bad):
                limit.write_text(bad, encoding="utf-8")
                with self.assertRaises(Denied):
                    work_action.capacity_limit(self.config, "worker")
        with self.assertRaises(Denied):
            self.call(action="ready")
        limit.write_text("max_doing = 2\n", encoding="utf-8")
        self.assertEqual(self.call(action="ready")["capacity_limit"], 2)
        role = self.config.roles["worker"]
        stripped = replace(role, policy=tuple(
            part for part in role.policy if Path(part).name != "work_limit.toml"))
        config = replace(self.config, roles={**self.config.roles, "worker": stripped})
        self.assertEqual(work_action.capacity_limit(config, "worker"), 1)

    def create_request(self, **request):
        request = dict(CREATE, **request)
        if set(request) - CREATE_FIELDS:
            raise ValueError
        key = work_records.text_field(request["idempotency_key"], "key", limit=128)
        return dict(request, item=work_writer._item_id("worker", key))

    def call(self, **request):
        if request.get("action") == "create":
            request = self.create_request(**request)
        return super().call(**request)

    def _create_response(self, message, key):
        body = message["body"]
        seed = {"id": body["item"], "title": body["title"],
                "origin": json.loads(body["origin"]) if "origin" in body else None,
                "status": body["status"], "rev": body["rev"], "holder": None,
                "created_at": message["at"], "updated_at": message["at"]}
        if "body" in body:
            seed["description"] = body["body"]
        if "scope" in body:
            seed["scope"] = body["scope"]
        if "smoke_refs" in body:
            seed["smoke_refs"] = body["smoke_refs"]
        record = {"kind": "direct", "actor": "worker", "idempotency_key": key,
                  "work_item": seed}
        return {"item": seed["id"], "rev": seed["rev"], "status": seed["status"],
                "record": record, "event": message["id"]}

    def create(self, via_call=False, **request):
        request = self.create_request(**request)
        key, item = request["idempotency_key"], request["item"]
        store = self.project.kernel_queues
        schema = work_records.declaration()
        lookup = self.project.snapshots.binding
        existing = work_action.catalog_lookup(store)(work_writer._message_id(item))
        if existing is not None:
            # The host replays one committed seed instead of producing another.
            work_writer.seed_request(
                schema, actor="worker", idempotency_key=key, title=request["title"],
                origin=request.get("origin"), description=request.get("description"),
                scope=request.get("scope"), smoke_refs=request.get("smoke_refs"),
                root=self.project.root, committed=(existing, existing["body"]))
            # Replay the committed thread with the host's acceptance facts so
            # an unavailable receipt fails exactly like any other read.
            work_action.apply(store, schema, "worker", {"action": "read", "item": item},
                              snapshots=self.project.snapshots, config=self.config)
            response = self._create_response(existing, key)
            work_action.update_catalog(
                store, schema, item, lookup,
                active=existing["body"]["status"] not in work_replay.TERMINAL)
            return response
        produced = (self.call(**request) if via_call else work_action.produce_create(
            request, "worker", schema=schema, root=self.project.root))
        if produced.get("truncated"):
            produced = self.read_pages(produced)
        seed = produced["record"]["work_item"]
        self.assertEqual(produced["record"], {
            "kind": "direct", "actor": "worker", "idempotency_key": key, "work_item": seed})
        write = dict(queue="work", id=work_writer._message_id(item), refs=[],
                     body=work_records.chain_body(seed, item, seed["rev"], "item", schema,
                                                  creator="worker"))
        guard = project_record_lock(self.project.root) if seed.get("smoke_refs") else nullcontext()
        with guard:
            work_action._publish_activation_intent(store, schema, item, lookup, write, None)
            message = store.append(**write, actor=work_catalog.WORKER, now=seed["created_at"])
        work_action.update_catalog(store, schema, item, lookup, active=True)
        return {**produced, "event": message["id"]}

    def apply(self, **request):
        if request.get("action") == "create":
            return self.create(**request)
        return work_action.apply(self.project.kernel_queues, work_records.declaration(), "worker", request,
                                 snapshots=self.project.snapshots, config=self.config)

    def messages(self):
        return self.project.kernel_queues.read("work", "host", cursor=0)["messages"]

    def smoke_pair(self, key):
        from mizu.smoke_retention import publish
        return publish(self.config.data, key, dict(status="pass", time=now(), result={}), None)["pair"]

    def test_smoke_retirement_handoff(self):
        from mizu import smoke_retention as gc

        data = self.config.data
        key = "a" * 32
        pair = Path(self.smoke_pair(key))
        identities = {key: gc.project_identity(pair)}
        pairs = {key: gc.read_pair(gc.Metadata(data), key)}
        read, append = gc.read_pair, work_action.QueueStore.append

        def scan():
            return gc._scan_refs_by_project(data, gc.Metadata(data), pairs)

        def overlap(metadata, smoke_id):
            checked = read(metadata, smoke_id)
            # Admission can move a checked pair, but cannot finish scanning.
            gc.admit_retirement_candidates(data, identities)
            with self.assertRaises(Busy):
                scan()
            return checked

        def commit(store, queue, *args, **kwargs):
            result = append(store, queue, *args, **kwargs)
            if queue == "work":
                with self.assertRaises(Busy):
                    scan()
                commits.append(result["id"])
            return result

        def publish(request):
            with patch.object(gc, "read_pair", overlap), patch.object(work_action.QueueStore, "append", commit):
                event = self.apply(**request)
            self.assertEqual(commits.pop(), event["event"])
            self.assertFalse(pair.exists())
            self.assertNotIn(key, scan())  # native GC does not pin rehearsal events
            self.assertEqual(self.apply(**request), event)
            return event

        commits = []
        seed = publish(dict(CREATE, smoke_refs=[key]))
        item = seed["item"]
        self.apply(action="doing", item=item, expected_rev=1, smoke_refs=[])
        wait = dict(action="wait", item=item, expected_rev=2, wait_smoke_refs=[key],
                    code_change=True)
        with self.assertRaises(Denied):
            self.apply(**wait)
        self.assertEqual(len(self.messages()), 2)
        gc._rollback_pending(data, [key], identities)
        publish(wait)

    def test_smoke_refs_survive_pair_expiry(self):
        self.install()
        key = "a" * 32
        create = dict(CREATE, smoke_refs=[key])
        with self.assertRaises(Denied):
            self.call(**create)
        self.assertFalse(self.messages())
        self.assertFalse(self.catalog()["coverage_incomplete"])
        pair = self.smoke_pair(key)
        seed = self.create(**create)
        item = seed["item"]
        doing = self.apply(action="doing", item=item, expected_rev=1)
        self.assertEqual(self.catalog()["active"][0]["view"]["smoke_refs"], [key])
        change = dict(action="doing", item=item, expected_rev=2)
        with self.assertRaises(work_records.ConversionError):
            self.apply(**change, smoke_refs=[key])  # no effect
        shutil.rmtree(pair)
        with self.assertRaises(Denied):
            self.apply(action="open", item=item, expected_rev=2)  # expired inheritance
        cleared = self.call(**change, smoke_refs=[])
        other = "b" * 32
        drop = dict(action="dropped", item=item, expected_rev=3, reason="obsolete")
        with self.assertRaises(Denied):
            self.apply(**drop, smoke_refs=[other])
        pair = self.smoke_pair(other)
        closed = self.apply(**drop, smoke_refs=[other])
        shutil.rmtree(pair)
        self.assertEqual(self.call(**drop, smoke_refs=[other]), closed)
        with self.assertRaises(ValueError):
            self.apply(**drop)  # would inherit []
        for event, refs in ((seed, [key]), (doing, [key]), (cleared, []), (closed, [other])):
            self.assertEqual(self.apply(action="read", item=item, event=event["event"])["smoke_refs"], refs)
        self.assertEqual(self.call(action="read", item=item)["smoke_refs"], [other])
        self.assertEqual(self.create(**create), seed)
        with self.assertRaises(Denied):
            self.apply(**CREATE)
        self.assertFalse(self.catalog()["active"])

    def test_read(self):
        self.install()
        seed = self.apply(**CREATE)
        request = dict(action="read", item=seed["item"])
        other = self.apply(**dict(CREATE, idempotency_key="two"))
        rows = self.messages()
        store = self.project.kernel_queues
        seq = rows[0]["seq"]
        delivered = store.delivered("work", seq, "role:worker")
        self.assertEqual(self.call(**request), dict(
            {key: seed[key] for key in ("item", "rev", "status", "event")},
            title="Test", at=rows[0]["at"]))
        self.assertEqual(store.delivered("work", seq, "role:worker"), delivered)
        with self.assertRaises(Denied):
            self.call(**dict(request, event=other["event"]))
        for bad in (dict(request, event="0" * 32), dict(request, expected_rev=1),
                    dict(request, item="wi_" + "0" * 32)):
            with self.assertRaises(ValueError):
                self.apply(**bad)
        text = self.file.read_text()
        start = text.index("[queues.work]")
        policy = text[start:].replace('operator = ["role:worker"]', '', 1).replace(
            'wake = ["role:worker"]', '', 1)
        self.file.write_text(text[:start] + policy.replace(
            'read = ["role:*", "operator", "host"]', 'read = ["operator", "host"]', 1))
        load(self.file)
        with self.assertRaises(Denied):
            self.call(**request)
        self.assertEqual(self.messages(), rows)

    def read_pages(self, page):
        chunks = [page["page"]]
        while "continue" in page:
            page = self.ctx.handle("result_read", {k: page["continue"][k] for k in ("cursor", "offset")})
            chunks.append(page["page"])
        return json.loads("".join(chunks))

    def test_driver_envelope(self):
        self.file.write_text(self.file.read_text().replace(
            '# reporter = "holder_attestation_v1"', 'worker = "holder_attestation_v1"').replace(
            'maximum_evidence_bytes = 8192', 'maximum_evidence_bytes = 65536'))
        self.install()
        # Separate writes assemble a row larger than 64 KiB after JSON escaping.
        text = "x" + "\x01" * 3999
        item = self.create(via_call=True, description=text, scope=text)["item"]
        doing = self.call(action="doing", item=item, expected_rev=1, reason=text)
        request = dict(action="read", item=item, event=doing["event"])
        page = self.call(**request)
        row = self.read_pages(page)
        self.assertEqual((row["description"], row["scope"], row["reason"]), (text,) * 3)

        evidence = dict(statement="")
        evidence["statement"] = "x" * (65536 - len(canonical(evidence)))
        done = self.call(action="done", item=item, expected_rev=2, reason=text, evidence=evidence)
        self.assertEqual(done["status"], "done")

        driver = self.config.drivers["work_action"]
        self.config = replace(self.config, drivers={"work_action": replace(driver, max_bytes=65536)})
        self.project = Project(self.config, self.project.name)
        self.ctx = self.context()
        with self.assertRaisesRegex(Denied, "response exceeds byte limit"):
            self.call(**request)

    def test_completion_rule_large_keys_roundtrip(self):
        long_key = "a" * 8193
        many_keys = [str(i) for i in range(4200)]
        required = [long_key] + many_keys
        toml_array = "[" + ", ".join(json.dumps(k) for k in required) + "]"
        text = self.file.read_text()
        text = text.replace('# reporter = "holder_attestation_v1"', 'worker = "holder_attestation_v1"')
        text = text.replace("maximum_evidence_bytes = 8192", "maximum_evidence_bytes = 65536")
        text = text.replace('required_keys = ["statement"]', f"required_keys = {toml_array}")
        self.file.write_text(text)
        self.install()
        evidence = {key: "v" for key in required}
        evidence[long_key] += "v" * (65536 - len(canonical(evidence)))
        self.assertEqual(len(canonical(evidence)), 65536)
        item = self.create()["item"]
        self.call(action="doing", item=item, expected_rev=1)
        request = dict(action="done", item=item, expected_rev=2, evidence=evidence)
        role = self.config.roles["worker"]
        tools = tool_definitions(role.capabilities, role=role, config=self.config)
        schema = next(t["inputSchema"] for t in tools if t["name"] == "mizu_driver_work_action")
        validate(dict(driver="work_action", request=request), schema)
        self.assertEqual(self.call(**request)["status"], "done")
        read = self.read_pages(self.call(action="read", item=item))
        self.assertEqual(read["completion_rule"]["required_keys"], required)
        self.assertEqual(read["completion_rule"]["maximum_evidence_bytes"], 65536)
        schema = self.config.drivers["work_action"].tool.response_schema
        validate(read, schema)

    def test_actions(self):
        seed = self.apply(**CREATE)
        self.assertEqual(self.apply(**CREATE), seed)
        item = seed["item"]
        for marker in work_records.RESERVED_TRANSITION_REASONS:
            with self.subTest(marker=marker), self.assertRaises(work_records.ConversionError):
                self.apply(action="doing", item=item, expected_rev=1, reason=marker)
        doing = self.apply(action="doing", item=item, expected_rev=1)
        opened = self.apply(action="open", item=item, expected_rev=2, reason="release")
        rows = self.messages()
        self.assertEqual([row["id"] for row in rows], [seed["event"], doing["event"], opened["event"]])
        self.assertEqual(rows[-1]["refs"], [doing["event"]])
        self.assertEqual((opened["status"], opened["rev"]), ("open", 3))
        with self.assertRaises(Denied):
            self.apply(**dict(CREATE, title="conflict"))
        with self.assertRaises(ValueError):
            self.apply(**CREATE, reason="extra")
        with self.assertRaises(ValueError):
            self.apply(action="doing", item=item, expected_rev=1)
        with self.assertRaisesRegex(KeyError, "item"):
            self.apply(action="doing")
        self.assertEqual(self.messages(), rows)

    def test_scope_revisions(self):
        self.install()
        create = dict(CREATE, description="Résumé 水", origin="受付", scope="α")
        seed = self.create(**create)
        item = seed["item"]
        self.call(action="open", item=item, expected_rev=1, scope="β", reason="clarify")
        self.call(action="doing", item=item, expected_rev=2)
        # Scope is descriptive and needs no reason, even at the same status.
        revise = dict(action="doing", item=item, expected_rev=3, scope="γ")
        self.apply(**revise)
        rows = self.messages()
        self.assertEqual([row["body"]["scope"] for row in rows], ["α", "β", "β", "γ"])
        current = self.thread(item)["item"]
        self.assertEqual((current["rev"], current["status"], current["scope"]), (4, "doing", "γ"))
        self.assertEqual(current["body"], create["description"])
        self.assertEqual(json.loads(current["origin"]), create["origin"])
        for bad in (CREATE, dict(create, scope="γ"), revise, dict(revise, expected_rev=4),
                    dict(revise, expected_rev=4, scope=" ")):
            with self.subTest(request=bad), self.assertRaises(
                    (Denied, ValueError, work_records.ConversionError)):
                self.apply(**bad)
        self.assertEqual(self.messages(), rows)
        # A scope edit without a reason is effective at the same status.
        self.call(action="doing", item=item, expected_rev=4, scope="δ")
        current = self.thread(item)["item"]
        self.assertEqual(current["scope"], "δ")
        rows = self.messages()

        drop = dict(action="dropped", item=item, expected_rev=5, reason="superseded")
        for bad in (dict(action="dropped", item=item, expected_rev=5),
                    dict(drop, expected_rev=3)):
            with self.subTest(request=bad), self.assertRaises(
                    (Denied, ValueError, work_records.ConversionError)):
                self.apply(**bad)
        self.assertEqual(self.messages(), rows)
        receipt = self.call(**drop)
        closed = self.messages()
        self.assertEqual(len(closed), 6)
        self.assertEqual(closed[-1]["refs"], [rows[-1]["id"]])
        self.assertEqual(receipt, dict(item=item, rev=6, status="dropped", event=closed[-1]["id"]))
        self.assertEqual(self.call(action="read", item=item), dict(
            receipt, at=closed[-1]["at"], previous_event=rows[-1]["id"],
            title="Test", description=create["description"], origin=create["origin"],
            scope="δ", reason=drop["reason"]))
        final = self.thread(item)["item"]
        self.assertEqual((final["rev"], final["status"], final["reason"]), (6, "dropped", drop["reason"]))
        for field in ("title", "body", "origin", "scope"):
            self.assertEqual(final[field], current[field])
        self.assertEqual(self.create(**create), seed)
        with self.assertRaises(Denied):
            self.call(action="open", item=item, expected_rev=6)
        self.assertEqual(self.messages(), closed)

    def thread(self, item):
        return work_view.project_thread(
            lambda args: query_queue(self.project.kernel_queues, actor="role:worker", **args),
            item, work_records.declaration(), snapshot_lookup=self.project.snapshots.binding)

    def test_revision_ceiling(self):
        self.install(slots=1)
        key = "a" * 32
        pair = self.smoke_pair(key)
        item = self.apply(**CREATE, smoke_refs=[key])["item"]
        doing = self.apply(action="doing", item=item, expected_rev=1)
        wait = dict(action="wait", item=item, expected_rev=2, code_change=True)
        work_action.validate_request(self.config.drivers["work_action"], dict(
            action="dropped", item=item, expected_rev=work_records.MAX_REVISIONS, reason="obsolete"))
        # Exercise an existing overlay without permitting a new one at the ceiling.
        # The ceiling is read as a local copy by each development module, so the
        # scenario must lower all of them together.
        with patch.multiple(work_view, MAX_REVISIONS=2), patch.object(work_replay, "MAX_REVISIONS", 2), \
                patch.object(work_items, "MAX_REVISIONS", 2), self.assertRaises(ValueError):
            self.apply(**wait)
        overlay = self.apply(**wait)
        drop = dict(action="dropped", item=item, expected_rev=2, expected_event=overlay["event"])
        other = self.apply(**dict(CREATE, idempotency_key="other"))["item"]
        claim = dict(action="doing", item=other, expected_rev=1)
        with self.assertRaisesRegex(Denied, "slots full"):
            self.apply(**claim)
        shutil.rmtree(pair)
        with patch.multiple(work_view, MAX_REVISIONS=2), patch.object(work_replay, "MAX_REVISIONS", 2), \
                patch.object(work_items, "MAX_REVISIONS", 2):
            for bad in (dict(drop, reason="obsolete", smoke_refs=[]), drop, dict(drop, reason="  "), dict(drop, action="open"),
                        dict(drop, reason="obsolete", expected_event=doing["event"])):
                with self.assertRaises((ValueError, work_records.ConversionError)):
                    self.apply(**bad)
            receipt = self.apply(**drop, reason=" obsolete ")
            self.assertEqual(self.apply(**drop, reason=" obsolete "), receipt)
            with self.assertRaises(ValueError):
                self.apply(**drop, reason="changed")
            with self.assertRaises(ValueError):
                self.apply(action="dropped", item=item, expected_rev=2, reason="obsolete")
            read = dict(action="read", item=item)
            closed = self.apply(**read)
            self.assertEqual((closed["rev"], closed["previous_event"], closed["reason"]),
                             (2, overlay["event"], "obsolete"))
            self.assertEqual(closed["smoke_refs"], [key])
            self.assertNotIn("wait", closed)
            self.assertIn("wait", self.apply(**read, event=overlay["event"]))
            self.assertEqual(self.catalog()["stale"], [])
            self.assertEqual(self.apply(**claim)["status"], "doing")
            seed = self.apply(**dict(CREATE, idempotency_key="ordinary"))
            ordinary = dict(action="dropped", item=seed["item"], expected_rev=1, reason="obsolete")
            transition = self.apply(**ordinary)
            self.assertEqual(transition["rev"], 2)
            self.assertEqual(self.apply(**ordinary), transition)
            with self.assertRaises(ValueError):
                self.apply(**dict(ordinary, expected_rev=2))

    def test_blocked_drop(self):
        self.install()
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        block = self.apply(action="blocked", item=item, expected_rev=2, code_change=True)
        read = dict(action="read", item=item)
        waiting = self.apply(**read)
        self.assertIn("wait", waiting)
        drop = dict(action="dropped", item=item, expected_rev=3)
        with self.assertRaises(Denied):
            self.call(**drop)
        receipt = self.call(**drop, reason="obsolete")
        self.assertEqual(self.apply(**drop, reason="obsolete"), receipt)
        with self.assertRaises(ValueError):
            self.apply(**drop, reason="changed")
        closed = self.apply(**read)
        self.assertEqual((closed["rev"], closed["previous_event"]), (4, block["event"]))
        self.assertNotIn("wait", closed)
        self.assertEqual(self.apply(**read, event=block["event"]), waiting)
        self.assertEqual(len(self.messages()), 4)

    def test_attested_done(self):
        self.install()
        config = self.file.read_text()
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        sid = self.project.snapshots.get()["id"]
        self.apply(action="bind", item=item, expected_rev=2, snapshot_id=sid)
        evidence = dict(statement="checked", detail=[True])
        done = dict(action="done", item=item, expected_rev=3, evidence=evidence)
        with self.assertRaises(Denied):
            self.call(**done)
        attestation = config.replace('# reporter = "holder_attestation_v1"', 'worker = "holder_attestation_v1"')
        self.file.write_text(attestation.replace(
            'maximum_evidence_bytes = 8192', f'maximum_evidence_bytes = {len(canonical(evidence))}'))
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        before = self.messages()
        with self.assertRaises(Denied):
            self.call(**dict(done, snapshot_id=sid))
        for bad in (dict(evidence={"statement": " "}),
                    dict(evidence=dict(evidence, statement="checked!"))):
            with self.subTest(bad=bad), self.assertRaises(work_records.ConversionError):
                self.apply(**dict(done, **bad))
        self.assertEqual(self.messages(), before)
        receipt = self.call(**done)
        body = self.messages()[-1]["body"]
        self.assertNotIn("snapshot", body)
        rule = dict(case="ordinary", require_holder=True, require_reason=False,
                    require_delivery=False, require_snapshot=False, require_retained=False,
                    required_keys=["statement"], maximum_evidence_bytes=len(canonical(evidence)))
        self.assertEqual(work_replay.checked_completion_bundle(body), dict(
            completion_rule=rule, completion_policy="holder_attestation_v1", completion_evidence=evidence,
            delivery_schema=1, delivery=json.loads(body["delivery"])))
        self.file.write_text(config.replace('maximum_evidence_bytes = 8192', 'maximum_evidence_bytes = 1'))
        read = self.call(action="read", item=item, event=receipt["event"])
        self.assertEqual(read["completion_rule"], rule)
        schema = self.config.drivers["work_action"].tool.response_schema
        validate(dict(read, completion_rule=None), schema)
        with self.assertRaises(Denied):
            validate(dict(read, completion_rule=dict(rule, unexpected=1)), schema)
        self.assertEqual((read["completion_policy"], read["proof"]), ("holder_attestation_v1", body["proof"]))
        self.assertEqual(self.call(**dict(done, evidence=dict(detail=[True], statement="checked"))), receipt)
        with self.assertRaises(Denied):
            self.call(**dict(done, evidence=dict(evidence, detail=[1])))
        with self.assertRaises(Denied):
            self.call(action="done", item=item, expected_rev=3, snapshot_id=sid)
        self.assertEqual(len(self.messages()), len(before) + 1)

        self.file.write_text(attestation.replace("require_reason = false", "require_reason = true"))
        unbound = self.apply(**dict(CREATE, idempotency_key="unbound"))["item"]
        self.apply(action="doing", item=unbound, expected_rev=1)
        self.apply(action="blocked", item=unbound, expected_rev=2, code_change=True)
        request = dict(done, item=unbound, reason="Reviewed")
        receipt = self.call(**request)
        self.assertEqual(self.apply(**request), receipt)
        read = self.call(action="read", item=unbound)
        self.assertNotIn("delivery", read)
        self.assertEqual(read["completion_rule"], dict(rule, require_reason=True, maximum_evidence_bytes=8192))

    def publish_verified(self):
        snapshots = self.project.snapshots
        first = snapshots.get()
        proof = dict(passed=True, code_digest=first["code_digest"])
        verified = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                    state="", run="next", outcome="wait", summary="Next", verification=proof)
        snapshots.publish(verified)
        return first, verified, proof

    def test_custom_done_unbound_snapshot_and_retired_policy_retry(self):
        self.install()
        original = self.file.read_text()
        self.file.write_text(original.replace('# reporter = "holder_attestation_v1"', 'worker = "review"') + """
[completion_evidence.policies.review.ordinary]
require_holder = true
require_reason = true
required_keys = ["summary", "review"]
require_delivery = false
require_snapshot = true
require_retained = false
[completion_evidence.policies.review.dropped]
require_holder = false
require_reason = false
required_keys = []
require_delivery = false
require_snapshot = false
require_retained = false
""")
        self.config = load(self.file)
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        _, verified, _ = self.publish_verified()
        done = dict(action="done", item=item, expected_rev=2, reason="ready", snapshot_id=verified["id"],
                    evidence=dict(summary="complete", review="ok", details=[True]))
        for key in ("evidence", "snapshot_id", "reason"):
            with self.subTest(key=key), self.assertRaises(work_records.ConversionError):
                self.apply(**{k: v for k, v in done.items() if k != key})
        with patch.object(self.project.snapshots, "_history_ids", return_value=set()):
            with self.assertRaisesRegex(work_records.ConversionError, "retained published history"):
                self.apply(**done)
        closed = self.call(**done)
        other = self.apply(**dict(CREATE, idempotency_key="correction"))["item"]
        self.apply(action="dropped", item=other, expected_rev=1, reason="obsolete")
        self.assertEqual(self.apply(action="done", item=other, expected_rev=2)["status"], "done")
        self.file.write_text(original)
        self.assertEqual(self.call(action="read", item=item)["completion_policy"], "review")
        self.assertEqual(self.call(**done), closed)
        with self.assertRaises(Denied):
            self.call(**dict(done, evidence=dict(done["evidence"], details=[1])))

    def test_verified_done(self):
        self.install()
        snapshots = self.project.snapshots
        first, verified, proof = self.publish_verified()
        create = dict(CREATE, scope="original")
        seed = self.apply(**create)
        item = seed["item"]
        done = dict(action="done", item=item, expected_rev=3, snapshot_id=verified["id"], reason="ready")
        self.apply(action="doing", item=item, expected_rev=1)
        with self.assertRaisesRegex(work_records.ConversionError, "prior exact snapshot"):
            self.apply(**dict(done, expected_rev=2))
        self.apply(**dict(done, action="bind", expected_rev=2))
        before = self.messages()
        with self.assertRaisesRegex(work_records.ConversionError, "inline evidence"):
            self.apply(**dict(done, evidence="ok"))
        for bad in (dict(snapshot_id=first["id"]), dict(scope="original"), dict(expected_rev=2),
                    dict(verification=proof)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.apply(**dict(done, **bad))
        config = self.file.read_text()
        for altered in (config.replace('"snapshot", "delivery.snapshot_id"', '"snapshot"'),
                        config.replace('# reporter = "holder_attestation_v1"', 'worker = "holder_attestation_v1"')):
            self.file.write_text(altered)
            with self.assertRaises(Denied):
                self.call(**done)
        self.file.write_text(config)
        self.assertEqual(self.messages(), before)
        receipt = self.call(**done)
        body = self.messages()[-1]["body"]
        self.assertEqual((receipt["status"], receipt["rev"], body["scope"]), ("done", 4, "original"))
        self.assertEqual(work_replay.checked_completion_bundle(body)["verification"], proof)
        self.assertEqual(self.apply(**done), receipt)
        self.assertEqual(self.apply(**create), seed)
        changed = dict(verified, verification=dict(proof, extra=True))
        with patch.object(snapshots, "binding", return_value=changed), self.assertRaises(ValueError):
            self.apply(**done)
        for bad in (dict(reason="different"), dict(snapshot_id=first["id"]), dict(expected_rev=4)):
            with self.assertRaises(ValueError):
                self.apply(**dict(done, **bad))
        self.assertEqual(len(self.messages()), 4)
        other = self.apply(**dict(CREATE, idempotency_key="other"))["item"]
        self.apply(action="doing", item=other, expected_rev=1)
        with self.assertRaises((ValueError, work_records.ConversionError)):
            self.apply(action="blocked", item=other, expected_rev=2, target_item=item)
        self.apply(**dict(done, action="bind", item=other, expected_rev=2))
        self.apply(action="doing", item=other, expected_rev=3, scope="changed")
        block = self.apply(action="blocked", item=other, expected_rev=4, code_change=True)
        request = dict(done, item=other, expected_rev=5)
        with patch.object(work_action, "require_capacity", side_effect=AssertionError):
            closed = self.apply(**request)
        self.assertEqual(self.apply(**request), closed)
        view = self.apply(action="read", item=other)
        self.assertEqual((view["previous_event"], view["scope"]), (block["event"], "changed"))
        self.assertNotIn("wait", view)

    def test_correct_interrupted_drop(self):
        evidence = dict(statement="checked")
        self.file.write_text(self.file.read_text().replace(
            '# reporter = "holder_attestation_v1"', 'worker = "holder_attestation_v1"').replace(
            'maximum_evidence_bytes = 8192', f'maximum_evidence_bytes = {len(canonical(evidence))}'))
        self.install()
        item = self.apply(**CREATE)["item"]
        store = self.project.kernel_queues
        with patch.object(store, "remove", side_effect=InterruptedError), self.assertRaises(InterruptedError):
            self.apply(action="dropped", item=item, expected_rev=1, reason="obsolete")
        drop = self.messages()[-1]["id"]
        done = dict(action="done", item=item, expected_rev=2, evidence=evidence, reason="already delivered")
        for bad, error in ((dict(reason=None), work_records.ConversionError),
                           (dict(reason=" "), work_records.ConversionError),
                           (dict(expected_rev=1), ValueError),
                           (dict(evidence=dict(statement="checked!")), work_records.ConversionError)):
            with self.assertRaises(error):
                self.apply(**dict(done, **bad))
        receipt = self.apply(**done)
        self.assertEqual(self.apply(**done), receipt)
        self.assertEqual(self.apply(action="read", item=item, event=drop)["reason"], "obsolete")
        self.assertFalse(self.catalog()["stale"])
        retirement, = store.read(work_catalog.RETIREMENTS_QUEUE, "host", cursor=0)["messages"]
        self.assertEqual(retirement["body"]["completion"], drop)

    def test_correct_drop_despite_embedded_pass(self):
        self.retained_done(correction=True)

    def test_retained_done_replays_immutable_receipt(self):
        self.retained_done(correction=False)

    def retained_done(self, *, correction):
        self.file.write_text(self.file.read_text().replace('check_reuse = false', 'check_reuse = true'))
        self.install()
        snapshot = self.project.snapshots.get()
        if correction:
            snapshots = self.project.snapshots
            snapshot = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                        state="", run="next", outcome="wait", summary="Next",
                                        verification=dict(passed=True, code_digest=snapshot["code_digest"]))
            snapshots.publish(snapshot)
        seed = self.apply(**CREATE)
        item = seed["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        self.apply(action="bind", item=item, expected_rev=2, snapshot_id=snapshot["id"])
        done = dict(action="done", item=item, expected_rev=3, snapshot_id=snapshot["id"])
        if correction:
            drop = self.apply(action="dropped", item=item, expected_rev=3, reason="obsolete")
            done.update(expected_rev=4)
            schema = work_records.declaration()
            previous, = work_replay.project(self.messages(), schema, snapshot_lookup=snapshots.binding)
            tail = dict(previous=previous, previous_event_id=drop["event"], expected_rev=4, reason="delivered")
            embedded = {key: snapshot[key] for key in ("id", "code_digest", "verification")}
            with self.assertRaisesRegex(work_records.ConversionError, "retained acceptance"):
                work_writer.append_completion(self.project.kernel_queues, schema, **tail, actor="worker",
                                              snapshot=embedded, snapshot_lookup=snapshots.binding,
                                              completion_evidence=self.config.completion_evidence)
        with self.assertRaises(Denied):
            self.call(**done)
        bound = acceptance.scope(self.project)
        run = self.ctx.run_dir.name
        record = dict(passed=True, snapshot_representable=True, unchanged_during_verification=True,
                      dependencies_unchanged=True, code_digest=snapshot["code_digest"], image=bound["image"],
                      run=run, commands=[dict(id="a" * 32, reason="exited", exit_code=0)])
        rid = acceptance.retain(self.project, record, bound, producer=dict(kind="verify", run=run, id=run))
        receipt = self.call(**done)
        rows = self.messages()
        bundle = work_replay.checked_completion_bundle(rows[-1]["body"])
        self.assertEqual(bundle["verification"]["receipt_id"], rid)
        self.assertEqual(bundle["verification_scope"], hashlib.sha256(work_writer.canonical(bound)).hexdigest())
        (self.project.root / acceptance._index(snapshot["code_digest"], bound)).unlink()
        self.file.write_text(self.file.read_text().replace('# reporter = "holder_attestation_v1"',
                                                           'worker = "holder_attestation_v1"'))
        self.assertEqual(self.call(**done), receipt)
        closed = self.call(action="read", item=item)
        self.assertEqual(closed["event"], receipt["event"])
        self.assertEqual(json.loads(closed["delivery"]), bundle["delivery"])
        self.assertEqual(self.apply(**CREATE), seed)
        (self.project.root / acceptance.object_name(self.project.root, rid)).unlink()
        with self.assertRaises(Denied):
            self.call(action="read", item=item, event=seed["event"])
        for request in (done, CREATE):
            with self.assertRaises(ValueError):
                self.apply(**request)
        self.assertEqual(self.messages(), rows)

    def test_bind_delivery(self):
        self.install()
        snapshots = self.project.snapshots
        first = snapshots.get()
        (self.project.workspace / "app.py").write_text("VALUE = 3\n")
        second = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                  state="", run="next", outcome="wait", summary="Next", verification=None)
        seed = self.apply(**CREATE)
        item = seed["item"]
        bind = dict(action="bind", item=item, expected_rev=2, snapshot_id=first["id"])
        with self.assertRaises(work_records.ConversionError):
            self.apply(**dict(bind, expected_rev=1))
        self.apply(action="doing", item=item, expected_rev=1)
        before = self.messages()
        for changes in (dict(snapshot_id=second["id"]), dict(snapshot_id="z" * 64),
                        dict(snapshot_id="0" * 64), dict(scope="other"),
                        dict(code_digest=first["code_digest"]), dict(action="doing")):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.apply(**dict(bind, **changes))
        self.assertEqual(self.messages(), before)
        snapshots.publish(second)
        protected = self.file.read_text()
        self.file.write_text(protected.replace('"snapshot", "delivery.snapshot_id"', '"snapshot"'))
        with self.assertRaises(Denied):
            self.call(**bind)
        self.assertEqual(self.messages(), before)
        self.file.write_text(protected)
        receipt = self.call(**bind, reason="selected")
        self.assertEqual((receipt["rev"], receipt["status"]), (3, "doing"))
        before = self.messages()
        self.assertEqual(work_replay.delivery_value(before[-1]["body"]), dict(
            snapshot_id=first["id"], code_digest=first["code_digest"],
            scope_digest=None, binding_rev=3))
        for rev in (2, 3):  # stale retry and no-op refresh
            with self.assertRaises((ValueError, work_records.ConversionError)):
                self.apply(**dict(bind, expected_rev=rev))
        self.assertEqual(self.messages(), before)
        self.apply(**dict(bind, expected_rev=3, snapshot_id=second["id"]))
        refreshed = work_replay.delivery_value(self.messages()[-1]["body"])
        self.assertEqual(refreshed["snapshot_id"], second["id"])
        self.apply(action="blocked", item=item, expected_rev=4, code_change=True)
        other = self.apply(**dict(CREATE, idempotency_key="other"))["item"]
        self.apply(action="doing", item=other, expected_rev=1)
        self.call(action="blocked", item=other, expected_rev=2, target_item=item)
        self.apply(action="doing", item=item, expected_rev=5)
        self.apply(action="doing", item=item, expected_rev=6, scope="new", reason="clarify")
        self.apply(action="dropped", item=item, expected_rev=7, reason="obsolete")
        for row in self.messages():
            body = row["body"]
            if body["item"] == item and body["rev"] >= 5:
                self.assertEqual(work_replay.delivery_value(body), refreshed)
        self.assertEqual(self.create(), seed)

    def test_delivery_replay_survives_history_rotation_but_requires_manifests(self):
        self.install(slots=2)
        snapshots = self.project.snapshots
        first = snapshots.get()
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        self.call(action="bind", item=item, expected_rev=2, snapshot_id=first["id"])

        snapshots.history_index = 1
        second = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                  state="", run="next", outcome="wait", summary="Next", verification=None)
        snapshots.publish(second)
        self.assertEqual(snapshots._history_ids(), [second["id"]])
        # Move even the merge ancestry window past the bound manifest.
        from mizu.storage import _automatic_snapshot_gc
        latest = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                  state="", run="latest", outcome="wait", summary="Latest")
        snapshots.publish(latest)
        self.assertGreater(_automatic_snapshot_gc(self.project, 2_000_000_000)["histories"], 0)
        self.call(action="bind", item=item, expected_rev=3, snapshot_id=latest["id"])
        before = self.messages()
        self.assertEqual(work_replay.delivery_value(before[-1]["body"])["snapshot_id"], latest["id"])
        with self.assertRaises(Denied):
            self.call(action="bind", item=item, expected_rev=4, snapshot_id=first["id"])
        self.assertEqual(self.messages(), before)

        other = self.apply(**dict(CREATE, idempotency_key="other"))["item"]
        self.apply(action="doing", item=other, expected_rev=1)
        self.apply(action="blocked", item=other, expected_rev=2, target_item=item)
        self.apply(action="doing", item=other, expected_rev=3)
        before = self.messages()
        (self.project.root / "snapshots" / f"{first['id']}.json").unlink()
        with self.assertRaises(Denied):
            self.call(action="open", item=item, expected_rev=4, reason="release")
        with self.assertRaises(Denied):
            self.call(action="blocked", item=other, expected_rev=4, target_item=item)
        self.assertEqual(self.messages(), before)

    def test_code_change_uses_publication_at_action_time(self):
        self.install(slots=2)
        item, other = (self.apply(**dict(CREATE, idempotency_key=k))["item"] for k in ("a", "b"))
        for key in (item, other):
            self.apply(action="doing", item=key, expected_rev=1)
        block = dict(action="blocked", item=item, expected_rev=2, code_change=True)
        before = self.messages()
        for bad in (dict(block, code_change=False), dict(block, code_change=1),
                    dict(block, digest="a" * 64), dict(block, target_item=other),
                    dict(block, scope="x"), dict(block, action="open")):
            with self.subTest(request=bad), self.assertRaises(Denied):
                self.call(**bad)
        self.assertEqual(self.messages(), before)

        snapshots = self.project.snapshots
        app = self.project.workspace / "app.py"
        app.write_text("VALUE = 3\n")
        current = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                   state="", run="update", outcome="wait", summary="Update", verification=None)
        snapshots.publish(current)
        app.write_text("VALUE = 4\n")
        receipt = self.call(**block)
        self.assertEqual((receipt["status"], receipt["rev"]), ("blocked", 3))
        self.assertEqual(self.thread(item)["item"]["wait"],
                         dict(kind="code_change", digest=current["code_digest"]))

        self.assertEqual(self.call(action="ready")["pending_count"], 1)
        # Historical replay needs no current baseline, even on a dependency hop.
        (self.project.root / "current.json").unlink()
        self.call(action="blocked", item=other, expected_rev=2, target_item=item)
        self.call(action="doing", item=item, expected_rev=3)
        self.assertIsNone(self.thread(item)["item"].get("wait"))
        before = self.messages()
        with self.assertRaises(Denied):
            self.call(**dict(block, expected_rev=4))
        self.assertEqual(self.messages(), before)

    def test_code_change_rejects_tampered_manifest(self):
        self.install()
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        before = self.messages()
        current = self.project.snapshots.get()
        manifest = self.project.root / "snapshots" / f"{current['id']}.json"
        manifest.write_text(json.dumps(dict(current, code_digest="0" * 64)))
        with self.assertRaises(Denied):
            self.apply(action="bind", item=item, expected_rev=2, snapshot_id=current["id"])
        with self.assertRaises(Denied):
            self.call(action="blocked", item=item, expected_rev=2, code_change=True)
        self.assertEqual(self.messages(), before)

    def blocked_dependency(self):
        self.install()
        target = self.apply(**CREATE)["item"]
        return target, self.block_on(target, "waiter")

    def block_on(self, target, key):
        item = self.apply(**dict(CREATE, idempotency_key=key))["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        blocked = self.apply(action="blocked", item=item, expected_rev=2, target_item=target)
        return dict(action="resolve", item=item, expected_rev=3, expected_event=blocked["event"])

    def test_resolve_byte_split_target_then_correct_drop(self):
        self.file.write_text(self.file.read_text().replace(
            '# reporter = "holder_attestation_v1"', 'worker = "holder_attestation_v1"'))
        target, resolve = self.blocked_dependency()
        self.apply(action="doing", item=target, expected_rev=1)
        self.apply(action="open", item=target, expected_rev=2, reason="release")
        self.apply(action="dropped", item=target, expected_rev=3, reason="obsolete")
        # One row per page: the single dependency grows from four to five pages.
        with patch.multiple(work_view, MAX_ROWS=1, MAX_PAGES=1, MAX_DEPENDENCY_THREADS=1,
                            MAX_THREAD_PAGES=5):
            receipt = self.apply(**resolve)
            self.apply(action="done", item=target, expected_rev=4,
                       evidence=dict(statement="checked"), reason="already delivered")
            with patch.object(work_view, "MAX_THREAD_PAGES", 4), self.assertRaisesRegex(
                    work_records.ConversionError, "exceeds 4 pages"):
                self.thread(resolve["item"])
            self.assertEqual(self.apply(**resolve), receipt)
            active, = self.catalog()["active"]
            self.assertEqual(active["tail_event"], receipt["event"])

    def test_resolve_transitive_dependency_budget(self):
        first, resolve = self.blocked_dependency()
        self.apply(action="dropped", item=first, expected_rev=1, reason="obsolete")
        middle = self.apply(**resolve)["item"]
        last = self.block_on(middle, "last")
        self.apply(action="dropped", item=middle, expected_rev=4, reason="obsolete")
        before = self.messages()
        with patch.object(work_view, "MAX_DEPENDENCY_THREADS", 1):
            with self.assertRaisesRegex(work_records.ConversionError, "dependency thread limit"):
                self.apply(**last)
            self.assertEqual(self.messages(), before)
        # Seven dependency pages plus one correction slot for each drop.
        with patch.multiple(work_view, MAX_ROWS=1, MAX_DEPENDENCY_THREADS=2, MAX_THREAD_PAGES=6):
            with self.assertRaisesRegex(work_records.ConversionError, "dependency page limit"):
                self.apply(**last)
            self.assertEqual(self.messages(), before)
        with patch.multiple(work_view, MAX_ROWS=1, MAX_DEPENDENCY_THREADS=2, MAX_THREAD_PAGES=7):
            receipt = self.apply(**last)
            current = self.apply(action="read", item=last["item"])
            self.assertEqual((current["status"], current["event"]), ("open", receipt["event"]))

    def test_resolve_dependency(self):
        target, resolve = self.blocked_dependency()
        item = resolve["item"]
        with self.assertRaises(Denied):
            self.call(**resolve)
        self.apply(action="dropped", item=target, expected_rev=1, reason="obsolete")
        before = self.messages()
        for bad in (dict(expected_event="0" * 32), dict(expected_rev=2), dict(reason="due")):
            with self.assertRaises(ValueError):
                self.apply(**dict(resolve, **bad))
        queues = self.project.kernel_queues.queues
        with patch.dict(queues, work=replace(queues["work"], write=("host",))), self.assertRaises(Denied):
            self.apply(**resolve)
        self.assertEqual(self.messages(), before)
        receipt = self.call(**resolve)
        self.assertEqual((receipt["status"], receipt["rev"]), ("open", 4))
        self.assertEqual(self.call(**resolve), receipt)
        self.assertEqual(len(self.messages()), len(before) + 1)
        self.call(action="doing", item=item, expected_rev=4)
        old = self.call(action="read", item=item, event=receipt["event"])
        self.assertEqual((old["holder"], old["previous_event"]), ("role:worker", resolve["expected_event"]))
        with self.assertRaises(Denied):
            self.call(**resolve)

    def test_manual_wait_policy(self):
        target, resolve = self.blocked_dependency()
        self.apply(action="dropped", item=target, expected_rev=1, reason="obsolete")
        path = self.project.root / "project.toml"
        path.write_text('work_item_wait_resolution = "manual"\n' + path.read_text())
        before = self.messages()
        with self.assertRaises(Denied):
            self.call(**resolve)
        self.assertEqual(self.messages(), before)
        self.call(**dict(resolve, action="open"))
        self.assertNotIn("proof", self.messages()[-1]["body"])

    def test_resolve_code_change(self):
        self.install()
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        item_id, wait_id = "a" * 32, "b" * 32
        self.smoke_pair(item_id)
        block = dict(action="blocked", item=item, expected_rev=2, code_change=True,
                     smoke_refs=[item_id], wait_smoke_refs=[wait_id])
        with self.assertRaises(Denied):
            self.call(**block)
        pair = self.smoke_pair(wait_id)
        blocked = self.call(**block)
        shutil.rmtree(pair)
        resolve = dict(action="resolve", item=item, expected_rev=3, expected_event=blocked["event"])
        with self.assertRaises(Denied):
            self.call(**resolve)
        snapshots = self.project.snapshots
        (self.project.workspace / "app.py").write_text("VALUE = 8\n")
        changed = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                   state="", run="change", outcome="wait", summary="Change", verification=None)
        snapshots.publish(changed)
        receipt = self.call(**resolve)
        body = self.messages()[-1]["body"]
        self.assertIn(changed["id"], self.config.queues["work"].reference_ids(body))
        self.assertEqual(body["smoke_refs"], [item_id])
        self.assertNotIn("wait", body)
        history = self.call(action="read", item=item, event=blocked["event"])
        self.assertEqual(history["smoke_refs"], [item_id])
        self.assertEqual(json.loads(history["wait"])["smoke_refs"], [wait_id])
        (self.project.root / "current.json").unlink()
        self.assertEqual(self.call(**resolve), receipt)

    def test_reconcile_bounded_code_change(self):
        item, request = self.blocked_code_change()
        snapshots = self.project.snapshots
        other = self.apply(**dict(CREATE, idempotency_key="other-kind"))["item"]
        self.apply(action="doing", item=other, expected_rev=1)
        self.apply(action="blocked", item=other, expected_rev=2, target_item=item)
        self.assertFalse(self.catalog()["coverage_incomplete"])
        before = self.messages()
        self.assertEqual(self.call(action="reconcile")["outcome"], "missing")
        self.assertEqual(self.messages(), before)
        changed = self.changed_snapshot()
        self.assertEqual(self.call(action="reconcile")["outcome"], "missing")
        snapshots.publish(changed)
        for bad in (dict(action="reconcile", target_item="bad"),
                    dict(action="reconcile", item=item),
                    dict(action="reconcile", expected_rev=1),
                    dict(action="reconcile", snapshot_id=changed["id"])):
            with self.assertRaises(Denied):
                self.call(**bad)
        self.assertEqual(self.messages(), before)
        self.call(action="ready")
        self.call(action="discover")
        self.assertEqual(self.messages(), before)
        path = self.project.root / "project.toml"
        path.write_text('work_item_wait_resolution = "manual"\n' + path.read_text())
        refused = self.call(action="reconcile")
        self.assertEqual(refused["outcome"], "refused")
        self.assertEqual(self.messages(), before)
        self.assertEqual(self.call(action="read", item=item)["status"], "blocked")
        path.write_text(path.read_text().replace('work_item_wait_resolution = "manual"\n', ""))
        opened = self.call(action="reconcile")
        self.assertEqual((opened["status"], opened["rev"], opened["outcome"]), ("open", 4, "opened"))
        row = self.messages()[-1]
        self.assertEqual(row["body"]["holder"], work_catalog.WORKER)
        self.assertEqual(row["refs"], [request["expected_event"]])
        self.assertEqual(json.loads(row["body"]["proof_bundle"])["evidence"],
                         dict(snapshot_id=changed["id"], code_digest=changed["code_digest"]))
        self.assertEqual(self.call(action="read", item=other)["status"], "blocked")
        again = self.call(action="reconcile")
        self.assertEqual(again["outcome"], "missing")
        self.assertEqual(len(self.messages()), len(before) + 1)
        with patch.object(work_action.catalog, "project_catalog",
                          return_value=dict(active=[], stale=[], incomplete=[{"item": item}],
                                            coverage_incomplete=True, item_filter=None)):
            with self.assertRaises(ValueError):
                self.apply(action="reconcile")
        self.assertEqual(len(self.messages()), len(before) + 1)

    def test_reconcile_one_per_pulse(self):
        self.install(slots=2)
        items = set()
        for key in ("first", "second"):
            item = self.apply(**dict(CREATE, idempotency_key=key))["item"]
            self.apply(action="doing", item=item, expected_rev=1)
            self.apply(action="blocked", item=item, expected_rev=2, code_change=True)
            items.add(item)
        self.project.snapshots.publish(self.changed_snapshot())
        before = len(self.messages())
        for n in (1, 2):
            opened = self.call(action="reconcile")
            self.assertEqual(opened["outcome"], "opened")
            items.remove(opened["item"])
            self.assertEqual(len(self.messages()), before + n)
        (self.project.root / "current.json").unlink()
        self.assert_refused(dict(action="reconcile"))

    def test_reconcile_live_object_hint(self):
        self.install(slots=3)
        target = self.apply(**dict(CREATE, idempotency_key="target"))["item"]
        self.apply(action="doing", item=target, expected_rev=1)
        waiter = self.apply(**dict(CREATE, idempotency_key="waiter"))["item"]
        self.apply(action="doing", item=waiter, expected_rev=1)
        blocked = self.call(action="blocked", item=waiter, expected_rev=2, target_item=target)
        code = self.apply(**dict(CREATE, idempotency_key="code"))["item"]
        self.apply(action="doing", item=code, expected_rev=1)
        self.apply(action="blocked", item=code, expected_rev=2, code_change=True)
        self.project.snapshots.publish(self.changed_snapshot())
        before = self.messages()
        self.assertEqual(self.call(action="reconcile", target_item=code)["outcome"], "missing")
        self.assert_refused(dict(action="reconcile", target_item=target))
        self.assertEqual(self.messages(), before)
        self.assertEqual(self.call(action="reconcile")["item"], code)
        self.apply(action="dropped", item=target, expected_rev=2, reason="done")
        self.assertEqual(self.call(action="reconcile")["outcome"], "missing")
        opened = self.call(action="reconcile", target_item=target)
        self.assertEqual((opened["item"], opened["status"], opened["rev"], opened["outcome"]),
                         (waiter, "open", 4, "opened"))
        row = self.messages()[-1]
        self.assertEqual(row["refs"], [blocked["event"]])
        self.assertEqual(json.loads(row["body"]["proof_bundle"])["evidence"],
                         dict(event=target, rev=3, state="dropped",
                              digest=work_replay.terminal_digest_of(self.thread(target)["item"])))
        self.assertEqual(self.call(action="reconcile", target_item=target)["outcome"], "missing")

    def test_publication_pulse(self):
        item, _ = self.blocked_code_change()
        prior = self.project.snapshots.get()
        with patch.object(self.ctx, "handle") as handle:
            self.assertEqual(publication_pulse(self.ctx, prior)["outcome"], "same-code")
            handle.assert_not_called()

        self.project.snapshots.publish(self.changed_snapshot())
        before = self.messages()
        with self.assertRaises(Denied):
            publication_pulse(self.context("searcher"), prior)
        self.assertEqual(self.messages(), before)
        result = publication_pulse(self.ctx, prior)
        self.assertEqual((result["outcome"], result["item"]), ("opened", item))
        self.assertEqual(self.call(action="read", item=item)["status"], "open")

    def test_item_dependency(self):
        self.install(slots=3)
        seed = self.apply(**CREATE)
        a = seed["item"]
        b, c = (self.apply(**dict(CREATE, idempotency_key=k))["item"] for k in ("b", "c"))
        for item in (a, b, c):
            self.apply(action="doing", item=item, expected_rev=1)
        block = dict(action="blocked", item=a, expected_rev=2, target_item=b, wait_smoke_refs=[])
        receipt = self.call(**block)
        self.assertEqual((receipt["status"], receipt["rev"]), ("blocked", 3))
        self.assertEqual(self.thread(a)["item"]["wait"],
                         dict(kind="object_resolved", subject=dict(type="work_item", id=b), smoke_refs=[]))
        self.assertEqual(self.apply(**CREATE), seed)
        self.apply(**dict(block, item=b, target_item=c))
        cycle = dict(block, action="wait", item=c, target_item=a)
        before = self.messages()
        with self.assertRaisesRegex(work_records.ConversionError, "cycle"):
            self.apply(**cycle)
        for bad in (block, dict(cycle, target_item=c), dict(cycle, target_item="wi_" + "0" * 32),
                    dict(cycle, target_item="bad"), dict(cycle, code_change=True)):
            with self.subTest(request=bad), self.assertRaises((ValueError, work_records.ConversionError)):
                self.apply(**bad)
        self.assertEqual(self.messages(), before)
        self.apply(action="doing", item=a, expected_rev=3)
        self.assertIsNone(self.thread(a)["item"].get("wait"))
        held = self.apply(**cycle)  # The old edge no longer participates.
        self.assertEqual(self.apply(**cycle), held)
        self.apply(action="doing", item=b, expected_rev=3)
        self.apply(action="blocked", item=b, expected_rev=4, target_item=c)
        self.apply(action="dropped", item=a, expected_rev=4, reason="obsolete")
        self.assertEqual(self.apply(**cycle), held)
        ready = self.call(action="ready")
        self.assertEqual(ready["pending_count"], 1)
        self.assertEqual(ready["rows"], [dict(item=c, kind="due", status="doing")])

    def record_ci(self, item, publication):
        view = self.thread(item)["item"]
        wait = view["wait"]
        sha = publication["published_sha"]
        path = self.project.root / "evidence/ci-waits" / f"{item}.{view['rev']}.result.json"
        path.parent.mkdir(exist_ok=True)
        record = dict(kind="ci", trust="external-untrusted", work_item=item, rev=view["rev"], holder="worker",
                      publication_id=publication["publication_id"], branch=wait["branch"], sha=sha,
                      wait_digest=digest(canonical(wait)), observed_at=now(), conclusion="failure",
                      checks=[dict(check=name, sha=sha, state="failure") for name in wait["checks"]])
        if wait["kind"] == "publication_ci":
            record.update(snapshot_id=wait["snapshot_id"], code_digest=wait["code_digest"])
        write_json(path, record)
        return path, record

    def test_pin_ci(self):
        install = self.install()
        stub = self.root / "status.py"
        calls = self.root / "calls"
        response = self.root / "response"
        stub.write_text('''import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from mizu.fs import lock
root = Path(__file__).parent
for name in ('publication.lock', 'work-action.lock'):
    with lock(Path(sys.argv[2]) / name, blocking=False, create=False):
        pass
with (root / 'calls').open('a') as log:
    print(json.dumps(json.load(sys.stdin)), file=log)
print((root / 'response').read_text())
''')
        command = json.dumps([sys.executable, "-I", str(stub), str(install / "src"),
                              str(self.project.root / "locks")])
        enabled = self.file.read_text().replace('"driver_tools"', '"driver_tools", "vcs_read"', 1).replace(
            'ci_branch = ""', 'ci_branch = "topic"').replace('command = []', 'command = ' + command, 1)
        self.file.write_text(enabled)
        publication = self.publication()
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        wait = self.call(action="wait", item=item, expected_rev=2, checks=["build"],
                         snapshot_id=self.project.snapshots.get()["id"], wait_smoke_refs=[])
        pin = dict(action="pin_ci", item=item, expected_rev=2, expected_event=wait["event"])
        self.assertEqual(self.call(action="ready")["unknown_count"], 1)
        inspect = dict(pin, action="ci_result")
        for request in (inspect, dict(pin, checks=["build"]), dict(pin, expected_event="0" * 32)):
            with self.assertRaises(Denied):
                self.call(**request)
        self.file.write_text(enabled.replace('publication_refs = ["publication_id"]', 'publication_refs = []'))
        with self.assertRaises(Denied):
            self.call(**pin)
        self.assertFalse(calls.exists())
        self.file.write_text(enabled)
        sha = publication["published_sha"]
        row = dict(check="build", sha=sha, state="success")
        for bad in (dict(complete=False, checks=[row]), dict(checks=[row, dict(row, sha="a" * 40)])):
            response.write_text(json.dumps(bad))
            with self.assertRaises(Denied):
                self.call(**pin)
        response.write_text(json.dumps(dict(checks=[row])))
        self.assertEqual(self.call(**pin), wait)
        self.assertEqual(self.call(**pin), wait)
        self.assertEqual(self.call(action="ready")["rows"], [dict(item=item, kind="due", status="doing")])
        self.assertEqual(self.call(**inspect), dict(wait, outcome="success", publication_id=publication["publication_id"],
                                                   sha=sha, snapshot_relation="exact",
                                                   checks=[dict(check="build", state="success")]))
        with self.assertRaises(Denied):
            self.call(**dict(inspect, expected_event="0" * 32))
        self.assertEqual([json.loads(line) for line in calls.read_text().splitlines()],
                         [dict(op="status", branch="topic", sha=sha)] * 3)
        path, _ = self.record_ci(item, publication)  # conflicting native failure
        self.assertEqual(self.call(action="ready")["unknown_count"], 1)
        with self.assertRaises(Denied):
            self.call(**inspect)
        self.config = load(self.file)
        queues = self.project.kernel_queues.queues
        with patch.dict(queues):
            del queues["work_ci_refs"]
            self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        path.unlink()

    def test_refusal_reason_boundary(self):
        for size in (4000, 4001):
            payload = dict(outcome="refused", reason="é" * size)
            facts = work_action.ci_result(dict(kind="publication_outcome", source_digest="a" * 64, outcome=payload))
            self.assertEqual(facts["reason"], "é" * 4000)
            self.assertIs(facts["reason_truncated"], size > 4000)

    def test_resolve_publication_supersession(self):
        self.install()
        granted = self.file.read_text().replace('"driver_tools"', '"driver_tools", "vcs_read"', 1)
        enabled = granted.replace('ci_branch = ""', 'ci_branch = "topic"') + DECLARATION
        self.file.write_text(enabled)
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        snapshots = self.project.snapshots
        first = snapshots.get()
        item = self.apply(**CREATE, scope="feature")["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        self.apply(action="bind", item=item, expected_rev=2, snapshot_id=first["id"])
        blocked = self.call(action="blocked", item=item, expected_rev=3, snapshot_id=first["id"], checks=["build"])
        resolve = dict(action="resolve", item=item, expected_rev=4, expected_event=blocked["event"])
        before = self.messages()

        def publish(run):
            (self.project.workspace / "app.py").write_text(f"VALUE = {run}\n")
            snap = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                    state="", run=str(run), outcome="wait", summary="change")
            snapshots.publish(snap)
            return dict(snapshot_id=snap["id"], code_digest=snap["code_digest"])

        conflict, _ = self.record_ci(item, self.publication())
        replacement = publish(8)
        outcome = host_records.write_publisher(
            self.project, kind=KIND, subject=dict(snapshot_id=first["id"], code_digest=first["code_digest"]),
            payload=dict(outcome="superseded", replacement=replacement))
        with self.assertRaises(work_records.ConversionError):  # conflicting terminal sources
            self.apply(**resolve)
        conflict.unlink()
        with self.assertRaises(Denied):  # decision alone is not a receipt
            self.call(**resolve)
        receipt = self.publication()
        self.assertEqual(before, self.messages())
        result = self.call(**resolve)
        row = self.messages()[-1]
        self.assertEqual(row["refs"], [blocked["event"]])
        body = row["body"]
        self.assertEqual(work_replay.checked_proof_bundle(body)["evidence"], dict(
            replacement, publication_id=receipt["publication_id"], receipt_digest=digest(canonical(receipt)),
            source_digest=outcome["record_digest"]))
        policy = self.config.queues["work"]
        self.assertIn(replacement["snapshot_id"], policy.reference_ids(body))
        self.assertIn(receipt["publication_id"], policy.reference_ids(body, publications=True))
        self.assertEqual(body["delivery"], before[-1]["body"]["delivery"])
        # The same exact publisher proof cannot reopen an undelivered item.
        other = self.apply(**dict(CREATE, idempotency_key="undelivered"))["item"]
        self.apply(action="doing", item=other, expected_rev=1)
        pending = self.apply(action="blocked", item=other, expected_rev=2, snapshot_id=first["id"], checks=["build"])
        with self.assertRaises(work_records.ConversionError):
            self.apply(action="resolve", item=other, expected_rev=3, expected_event=pending["event"])
        snapshots.history_index = 1
        publish(9)
        second = publish(10)
        self.assertNotIn(replacement["snapshot_id"], snapshots._history_ids())
        self.assertEqual(self.call(**resolve), result)
        view = self.apply(action="read", item=item)
        self.assertEqual((view["status"], view["holder"], view["scope"]), ("open", "role:worker", "feature"))
        self.assertNotIn("wait", view)
        for disabled in (enabled.replace('"driver_tools", "vcs_read"', '"driver_tools"'),
                         enabled.replace("wake = true", "wake = false")):
            self.file.write_text(disabled)
            with self.assertRaises(Denied):
                self.call(**resolve)
        self.file.write_text(enabled)
        self.apply(action="doing", item=item, expected_rev=5)

        self.apply(action="bind", item=item, expected_rev=6, snapshot_id=second["snapshot_id"])
        blocked = self.apply(action="blocked", item=item, expected_rev=7,
                             snapshot_id=second["snapshot_id"], checks=["build"])
        host_records.write_publisher(self.project, kind=KIND, subject=second,
                                     payload=dict(outcome="superseded", replacement=publish(11)))
        self.publication(queues=self.config.queues)
        self.apply(action="resolve", item=item, expected_rev=8, expected_event=blocked["event"])
        with patch.object(ReceiptKeyObservation, "_read_inventory", autospec=True,
                          side_effect=ReceiptKeyObservation._read_inventory) as scans:
            for count in (1, 2):
                self.assertEqual(self.apply(action="read", item=item)["rev"], 9)
                self.assertEqual(scans.call_count, count)
            for count, action in enumerate(("discover", "ready"), start=3):
                self.assertIn(item, [row["item"] for row in self.apply(action=action)["rows"]])
                self.assertEqual(scans.call_count, count)
            with patch.dict(os.environ, MIZU_CONFIG=str(self.file)), patch("builtins.print"):
                self.assertEqual(work_view.main([self.project.name, "--item", item]), 0)
            self.assertEqual(scans.call_count, 5)

    def test_ready_publication_outcomes(self):
        self.install()
        granted = self.file.read_text().replace('"driver_tools"', '"driver_tools", "vcs_read"', 1)
        enabled = granted.replace('ci_branch = ""', 'ci_branch = "topic"') + DECLARATION
        self.file.write_text(enabled)
        project = Project(load(self.file), self.project.name)
        snapshots = project.snapshots
        first = snapshots.get()
        item = self.create()["item"]
        self.call(action="doing", item=item, expected_rev=1)
        wait = self.call(action="wait", item=item, expected_rev=2, snapshot_id=first["id"], checks=["build"])
        inspect = dict(action="ci_result", item=item, expected_rev=2, expected_event=wait["event"])
        path, _ = self.record_ci(item, self.publication())
        due = [dict(item=item, kind="due", status="doing")]
        self.assertEqual(self.call(action="ready")["rows"], due)
        newer = snapshots.create(snapshots.capture_files(project.workspace), goal="Goal", state="new",
                                 run=None, outcome="wait", summary="new")
        replacement = dict(snapshot_id=newer["id"], code_digest=newer["code_digest"])
        host_records.write_publisher(
            project, kind=KIND, subject=dict(snapshot_id=first["id"], code_digest=first["code_digest"]),
            payload=dict(outcome="superseded", replacement=replacement))
        self.assertEqual(self.call(action="ready")["unknown_count"], 1)  # conflicting terminal sources
        with self.assertRaises(Denied):
            self.call(**inspect)
        path.unlink()
        result = self.call(**inspect)
        self.assertEqual(result["outcome"], "superseded")
        self.assertEqual(result["replacement_snapshot"], newer["id"])
        self.assertNotIn("checks", result)
        self.assertEqual(self.call(action="ready")["rows"], due)
        for disabled in (enabled.replace("wake = true", "wake = false"), enabled.replace('"topic"', '"other"')):
            self.file.write_text(disabled)
            self.assertEqual(self.call(action="ready")["unknown_count"], 1)

    def test_publication_ci_waits(self):
        from mizu.storage import _automatic_snapshot_gc

        self.install()
        context = dict(project_root=str(self.project.root), config_file=str(self.file),
                       project=self.project.name, role="worker", run_id=self.ctx.run_dir.name)

        def invoke(**request):
            return work_action.main(dict(context=context, request=request))

        snapshots = self.project.snapshots
        first = snapshots.get()
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        base = dict(action="blocked", item=item, expected_rev=2, snapshot_id=first["id"])
        block = dict(base, checks=["unit", "build"])
        before = self.messages()
        original = self.file.read_text()
        granted = original.replace('"driver_tools"', '"driver_tools", "vcs_read"', 1)
        enabled = granted.replace('ci_branch = ""', 'ci_branch = "topic"')
        for missing in (granted, original.replace('ci_branch = ""', 'ci_branch = "topic"'),
                        enabled.replace('wait.snapshot_id?', 'wait.snapshot_id'),
                        enabled.replace(', "wait.snapshot_id?"', ''),
                        enabled.replace(', "kind=wait:body.snapshot_id?"', '')):
            self.file.write_text(missing)
            with self.assertRaises((ValueError, Denied)):
                invoke(**block)
        self.file.write_text(enabled)
        self.config = load(self.file)
        for bad in (base, dict(block, branch="other"), dict(block, code_digest=first["code_digest"]),
                    dict(block, publication_id="a" * 64), dict(block, checks=["x", "x"])):
            with self.subTest(request=bad), self.assertRaises((ValueError, Denied)):
                self.apply(**bad)
        self.assertEqual(self.messages(), before)
        self.call(**block)
        unknown = self.call(action="ready")
        self.assertFalse(unknown["coverage_complete"])
        self.assertEqual(unknown["rows"], [dict(item=item, kind="unknown", status="blocked")])
        expected = dict(kind="publication_ci", snapshot_id=first["id"], code_digest=first["code_digest"],
                        branch="topic", checks=["build", "unit"])
        self.assertEqual(self.thread(item)["item"]["wait"], expected)
        self.apply(action="doing", item=item, expected_rev=3)
        held = dict(block, action="wait", expected_rev=4)
        result = invoke(**held)
        self.assertEqual(self.thread(item)["item"]["wait"], expected)
        for row in (self.messages()[-3], self.messages()[-1]):
            self.assertEqual(list(self.config.queues["work"].reference_ids(row["body"])), [first["id"]])

        snapshots.history_index = 1
        for run in ("next", "latest"):
            snapshots.publish(snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                              state="", run=run, outcome="wait", summary=run))
        self.assertGreater(_automatic_snapshot_gc(self.project, 2_000_000_000)["histories"], 0)
        self.file.write_text(enabled.replace('ci_branch = "topic"', 'ci_branch = "new"'))
        self.assertEqual(invoke(**dict(held, checks=expected["checks"])), result)
        with self.assertRaises(ValueError):
            invoke(**dict(held, checks=["build"]))
        invoke(action="doing", item=item, expected_rev=4, expected_event=result["event"])
        before = self.messages()
        with self.assertRaises(Denied):
            self.apply(**dict(block, expected_rev=5))
        (self.project.root / "snapshots" / (first["id"] + ".json")).unlink()
        with self.assertRaises(Denied):
            invoke(action="open", item=item, expected_rev=5)
        self.assertEqual(self.messages(), before)

    def publication(self, *, queues=()):
        snapshot = self.project.snapshots.get()
        return Publication.record_external(
            self.project.root, branch="topic", queues=queues, published_sha="c" * 40,
            code_digest=snapshot["code_digest"], approval="operator-review",
            projection=public_source_identity(snapshot["files"]))

    def test_wait_refs_count_toward_canonical_bound(self):
        wait = {
            "kind": "ci", "publication_id": "a" * 64, "branch": "main",
            "sha": "b" * 40, "checks": [f"{i:02d}" for i in range(8)],
            "smoke_refs": [f"{i:032x}" for i in range(64)],
        }
        delta = work_records.MAX_WAIT_BYTES - len(canonical(wait))
        checks = wait["checks"]
        for index in range(len(checks)):
            add = min(delta, 256 - len(checks[index]))
            checks[index] += "x" * add
            delta -= add
            if not delta:
                break
        self.assertEqual(delta, 0)
        self.assertEqual(work_writer._normalized_wait(wait), wait)
        wait["checks"][-1] += "x"
        with self.assertRaisesRegex(work_records.ConversionError, "byte bound"):
            work_writer._normalized_wait(wait)

    def test_proposal_waits(self):
        self.file.write_text(self.file.read_text().replace('observation_queue = ""',
                                                           'observation_queue = "proposals"'))
        self.install()
        key = self.publication()["publication_id"]
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        block = dict(action="blocked", item=item, expected_rev=2, publication_id=key, proposal_id="42")
        before = self.messages()
        original = self.file.read_text()
        granted = original.replace('"driver_tools"', '"driver_tools", "vcs_read"', 1)
        self.file.write_text(granted)
        self.config = load(self.file)
        with self.assertRaises(Denied):
            self.call(**block)  # no complete inventory
        head = dict(repo="owner/repo", ref="topic", sha="c" * 40)
        base = dict(repo="owner/repo", ref="main", sha="d" * 40)
        inventory = self.project.root / "vcs-poll.json"

        def observe(sha, state="open", *, complete=True, target=base, mergeable=None):
            row = dict(id="42", state=state, draft=False, mergeable=mergeable, head=dict(head, sha=sha), base=target)
            event = vcs.record_proposal_state(self.project, row, enumeration_complete=complete)
            write_json(inventory, {"proposal_complete_messages": {"42": event["id"]}})
            return event["id"]

        observe("e" * 40)
        with self.assertRaises(Denied):
            self.apply(**block)
        observe(head["sha"])
        queues = self.project.kernel_queues.queues
        private = replace(queues["proposals"], read=("operator",))
        with patch.dict(queues, proposals=private), self.assertRaises(Denied):
            self.apply(**block)
        self.file.write_text(original)
        with self.assertRaises(Denied):
            self.call(**block)
        self.file.write_text(granted)
        for bad in (dict(block, head=head), dict(block, base=base), dict(block, checks=["ci"]),
                    dict(block, publication_id="0" * 64), dict(block, proposal_id="42\n")):
            with self.subTest(request=bad), self.assertRaises((Denied, ValueError)):
                self.apply(**bad)
        self.assertEqual(self.messages(), before)
        block["wait_smoke_refs"] = []
        expected = dict(kind="proposal_merged", publication_id=key, proposal_id="42", head=head, base=base,
                        smoke_refs=[])
        blocked = self.call(**block)
        self.assertEqual(self.thread(item)["item"]["wait"], expected)
        self.assertEqual(self.call(action="ready")["pending_count"], 1)
        policy = dict(work_action.work_policy(), ready_proposal_budget=0)
        with patch.object(work_action, "work_policy", return_value=policy):
            self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        self.file.write_text(original)
        self.assertEqual(self.call(action="ready")["unknown_count"], 1)
        self.file.write_text(granted)
        with patch.dict(queues, proposals=private):
            self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        for options in (dict(complete=False), dict(target=dict(base, ref="other")), dict(state="merged")):
            observe(head["sha"], **options)
            self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        pin = dict(action="pin_merge", item=item, expected_rev=3, expected_event=blocked["event"])
        refs = queues["work_merge_refs"]
        for invalid in (replace(refs, write=()), replace(refs, retain_days=1)):
            with patch.dict(queues, work_merge_refs=invalid), self.assertRaises(Denied):
                self.apply(**pin)
        self.assertEqual(self.call(**pin), blocked)
        self.assertEqual(self.apply(action="ready")["rows"], [dict(item=item, kind="due", status="blocked")])
        observe(head["sha"])
        self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        with patch.dict(queues):
            del queues["work_merge_refs"]
            self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        self.apply(action="doing", item=item, expected_rev=3)
        held = dict(block, action="wait", expected_rev=4)
        result = self.call(**held)
        self.assertEqual(self.apply(action="ready")["pending_count"], 1)
        pin = dict(action="pin_merge", item=item, expected_rev=4, expected_event=result["event"])
        with self.assertRaises(Denied):
            self.call(**pin)
        observe(head["sha"], state="merged")
        with self.assertRaises(Denied):
            self.call(**dict(pin, expected_event=self.messages()[-2]["id"]))
        self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        self.assertEqual(self.call(**pin), result)
        self.assertEqual(self.apply(**pin), result)
        store = self.project.kernel_queues
        pointer = store.message(work_action.pin_key(store, "work_merge_refs", result["event"]), "role:worker")
        self.assertEqual(pointer["author"], "role:worker")
        self.assertEqual(pointer["refs"], [result["event"], pointer["body"]["observation_id"]])
        latest = observe(head["sha"], state="merged", mergeable=True)
        self.assertNotEqual(latest, pointer["body"]["observation_id"])
        self.assertEqual(self.call(**pin), result)
        self.assertEqual(store.message(pointer["id"], "role:worker"), pointer)
        self.assertIsNone(proposal_waits.merge_record(self.project, dict(id=item, rev=4, holder="worker")))
        with patch.dict(queues, work_merge_refs=replace(refs, read=())):
            self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        self.assertEqual(self.apply(action="ready")["rows"], [dict(item=item, kind="due", status="doing")])
        observe(head["sha"])
        self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        self.assertEqual(self.thread(item)["item"]["wait"], expected)
        rows = self.messages()
        pins = [pin for row in rows for pin in queues["work"].reference_ids(row["body"], publications=True)]
        self.assertEqual(pins, [key, key])
        observe("e" * 40)
        self.assertEqual(self.call(**held), result)
        inventory.unlink()
        self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        self.assertEqual(self.apply(**held), result)
        with self.assertRaises(Denied):
            self.call(**{k: v for k, v in held.items() if k != "wait_smoke_refs"})
        with self.assertRaises(ValueError):
            self.apply(**dict(held, proposal_id="43"))
        self.assertEqual(self.messages(), rows)
        self.apply(action="doing", item=item, expected_rev=4, expected_event=result["event"])
        # A fresh wait without a reference still accepts the native route.
        observe(head["sha"], state="merged")
        self.apply(**dict(block, expected_rev=5))
        native = dict(id=item, rev=6, holder="worker", wait=expected, updated_at=self.messages()[-1]["at"])
        shared = proposal_waits.shared_store(self.project)
        shared.put(proposal_waits._envelope(native), writer="host.vcs")
        self.assertEqual(self.apply(action="ready")["rows"], [dict(item=item, kind="due", status="blocked")])
        observe(head["sha"])
        self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        (self.project.root / "evidence/publications" / (key + ".external.json")).unlink()
        with self.assertRaises(Denied):
            self.call(action="open", item=item, expected_rev=6)

    def test_receipt_ci_waits(self):
        self.install()
        publication = self.publication()
        key = publication["publication_id"]
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        base = dict(action="blocked", item=item, expected_rev=2)
        block = dict(base, publication_id=key, checks=["unit / β", "build"], wait_smoke_refs=[])
        before = self.messages()
        with self.assertRaises(Denied):
            self.call(**block)
        original = self.file.read_text()
        granted = original.replace('"driver_tools"', '"driver_tools", "vcs_read"', 1)
        self.file.write_text(granted.replace(', "kind=wait:body.publication_id"', ''))
        with self.assertRaises(Denied):
            self.call(**block)
        self.file.write_text(granted)
        self.config = load(self.file)
        for bad in (dict(base, checks=["build"]), dict(base, publication_id=key),
                    dict(block, code_change=True), dict(block, branch="topic"), dict(block, sha="c" * 40),
                    dict(block, publication_id="0" * 64), dict(block, checks=["x", "x"]),
                    dict(block, checks=["bad\n"]), dict(block, checks=[str(i) * 256 for i in range(8)])):
            with self.subTest(request=bad), self.assertRaises((Denied, ValueError)):
                self.apply(**bad)
        self.assertEqual(self.messages(), before)
        self.call(**block)
        expected = dict(kind="ci", publication_id=key, branch="topic", sha="c" * 40,
                        checks=["build", "unit / β"], smoke_refs=[])
        self.assertEqual(self.thread(item)["item"]["wait"], expected)
        path, record = self.record_ci(item, publication)
        inspect = dict(action="ci_result", item=item, expected_rev=3, expected_event=self.call(action="read", item=item)["event"])
        failure = self.call(**inspect)
        self.assertEqual(failure["outcome"], "failure")
        self.assertEqual(failure["checks"], [dict(check=c, state="failure") for c in expected["checks"]])
        self.call(**dict(inspect, action="pin_ci"))
        path.unlink()  # The producer reused the native result without an adapter.
        self.assertEqual(self.call(**inspect), failure)
        self.assertEqual(self.call(action="ready")["rows"], [dict(item=item, kind="due", status="blocked")])
        with patch.object(work_action, "work_policy", return_value=dict(work_action.work_policy(), ready_ci_budget=0)):
            self.assertEqual(self.apply(action="ready")["unknown_count"], 1)
        self.file.write_text(original)
        self.assertEqual(self.call(action="ready")["unknown_count"], 1)
        self.file.write_text(granted)
        write_json(path, dict(record, wait_digest="a" * 64))
        self.assertEqual(self.call(action="ready")["unknown_count"], 1)
        self.apply(action="doing", item=item, expected_rev=3)
        held = dict(block, action="wait", expected_rev=4)
        result = self.call(**held)
        self.assertEqual(self.thread(item)["item"]["wait"], expected)
        self.assertEqual(self.apply(**dict(held, checks=expected["checks"])), result)
        with self.assertRaises((Denied, work_records.ConversionError)):
            self.apply(**dict(held, checks=["build"]))
        self.apply(action="doing", item=item, expected_rev=4, expected_event=result["event"])
        rows = self.messages()
        with patch.object(Publication, "read_receipt", return_value=dict(publication, branch="other")):
            with self.assertRaises(Denied):
                self.apply(action="open", item=item, expected_rev=5)
        (self.project.root / "evidence/publications" / (key + ".external.json")).unlink()
        with self.assertRaises(Denied):
            self.apply(action="open", item=item, expected_rev=5)
        self.assertEqual(self.messages(), rows)

    def test_close_held_wait(self):
        self.file.write_text(self.file.read_text().replace(
            '# reporter = "holder_attestation_v1"', 'worker = "holder_attestation_v1"'))
        self.install()
        for action, proof in (("done", dict(evidence=dict(statement="checked"))),
                              ("dropped", dict(reason="obsolete"))):
            item = self.apply(**dict(CREATE, idempotency_key=action))["item"]
            doing = self.apply(action="doing", item=item, expected_rev=1)
            self.apply(action="wait", item=item, expected_rev=2, code_change=True)
            read = dict(action="read", item=item)
            wait = self.apply(**read)
            close = dict(action=action, item=item, expected_rev=2, **proof)
            pinned = dict(close, expected_event=wait["event"])
            stale = dict(close, expected_event=doing["event"])
            for bad in (close, stale):
                with self.assertRaises(ValueError):
                    self.apply(**bad)
            receipt = self.call(**pinned)
            self.assertEqual(self.apply(**pinned), receipt)
            for bad in (close, stale, dict(close, expected_event=receipt["event"])):
                with self.assertRaises(ValueError):
                    self.apply(**bad)
            closed = self.apply(**read)
            self.assertEqual((closed["status"], closed["rev"], closed["previous_event"]), (action, 3, wait["event"]))
            self.assertNotIn("wait", closed)
            self.assertEqual(self.apply(**read, event=wait["event"]), wait)
            self.assertEqual(self.catalog()["active"], [])

    def test_held_wait(self):
        self.install()
        item = self.apply(**CREATE, scope="α", description="details")["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        snapshot = self.project.snapshots.get()
        bound = self.apply(action="bind", item=item, expected_rev=2, snapshot_id=snapshot["id"])
        request = dict(action="wait", item=item, expected_rev=3, reason="pause",
                       code_change=True)
        receipt = self.call(**request)
        rows = self.messages()
        self.assertEqual(receipt, dict(item=item, rev=3, status="doing", event=rows[-1]["id"]))
        self.assertEqual(rows[-1]["refs"], [bound["event"]])
        self.assertEqual(self.thread(item)["item"]["delivery"], rows[-2]["body"]["delivery"])
        self.assertEqual(json.loads(rows[-1]["body"]["body"]),
                         dict(kind="code_change", digest=snapshot["code_digest"]))
        self.assertEqual(self.apply(**request), receipt)
        resume = dict(action="doing", item=item, expected_rev=3)
        for bad in (resume, dict(resume, action="open"), dict(resume, expected_event=bound["event"]),
                    dict(resume, action="done", snapshot_id=snapshot["id"]),
                    dict(resume, action="dropped", reason="obsolete"), dict(request, reason="changed"),
                    dict(request, target_item=item), dict(request, action="blocked")):
            with self.subTest(request=bad), self.assertRaises((Denied, ValueError, work_records.ConversionError)):
                self.apply(**bad)
        self.assertEqual(self.messages(), rows)
        view = self.call(action="read", item=item)
        self.assertEqual(view, dict(receipt, title="Test", description="details", scope="α",
                                    at=rows[-1]["at"], previous_event=bound["event"],
                                    reason="pause", holder="role:worker", wait=rows[-1]["body"]["body"],
                                    delivery=rows[-2]["body"]["delivery"]))
        self.assertEqual(self.messages(), rows)
        resumed = self.call(**resume, expected_event=view["event"])
        self.assertEqual((resumed["status"], resumed["rev"]), ("doing", 4))
        self.assertEqual(self.messages()[-1]["refs"], [receipt["event"]])
        self.assertEqual(self.messages()[-1]["body"]["delivery"], rows[-2]["body"]["delivery"])
        read = dict(action="read", item=item)
        self.assertEqual(self.call(**read, event=self.call(**read)["previous_event"]), view)
        before = self.call(**read, event=view["previous_event"])
        self.assertEqual(before, dict(bound, title="Test", description="details", scope="α",
                                      at=rows[-2]["at"], previous_event=rows[-3]["id"],
                                      holder="role:worker", delivery=view["delivery"]))
        with self.assertRaises(ValueError):
            self.apply(**request)
        wait = dict(action="wait", item=item, expected_rev=4, code_change=True)
        key = "a" * 32
        pair = self.smoke_pair(key)
        for bad in (dict(wait, smoke_refs=[]), dict(wait, wait_smoke_refs=[key, key]),
                    dict(wait, wait_smoke_refs=["b" * 32]), dict(resume, expected_rev=4, wait_smoke_refs=[])):
            with self.assertRaises(Denied):
                self.call(**bad)
        original = wait
        wait = dict(wait, wait_smoke_refs=[key])
        held = self.call(**wait)
        shutil.rmtree(pair)
        self.assertEqual(json.loads(self.messages()[-1]["body"]["body"])["digest"], snapshot["code_digest"])
        (self.project.root / "current.json").unlink()
        self.assertEqual(self.call(**wait), held)
        for changed in (original, dict(wait, wait_smoke_refs=[])):
            with self.assertRaises(Denied):
                self.call(**changed)
        self.apply(action="open", item=item, expected_rev=4, expected_event=held["event"])
        self.assertEqual(self.messages()[-1]["refs"], [held["event"]])
        self.apply(action="doing", item=item, expected_rev=5)

    def test_rechecks_deployment_policy_and_acl(self):
        self.install()
        text = self.file.read_text()
        start = text.index("[queues.work]")
        for old, new in [('remove = ["role:worker"]\nreplace = []\nquery_indexes = ["kind", "item", "candidate"]',
                          'remove = []\nreplace = []\nquery_indexes = ["kind", "item", "candidate"]'),
                         ('generic_write = false', 'generic_write = true'),
                         ('write = ["role:worker", "host", "operator"]', 'write = ["host"]')]:
            changed = text[:start] + text[start:].replace(old, new, 1)
            self.assertNotEqual(text, changed)
            self.file.write_text(changed)
            load(self.file)
            if old.startswith("generic_write"):
                with self.assertRaises(Denied):
                    self.call(**CREATE)
            else:
                # Creation produces a record without writing the work or
                # catalog queues, so their ACLs no longer gate it.
                self.call(**CREATE)
            self.assertEqual(self.messages(), [])
            self.assertFalse(self.catalog()["incomplete"])

    def test_rejects_automatic_eviction(self):
        self.install()
        seed = self.create()
        text = self.file.read_text()

        def messages():
            return [self.project.kernel_queues.read(name, "host", cursor=0)["messages"]
                    for name in ("work", *work_action.CATALOG_QUEUES)]

        before = messages()
        for queue, old, new in (
                ("work", "retain_days = 0", "retain_days = 1"),
                (work_catalog.QUEUE, "retain_days = 0", "retain_last = 1"),
                (work_catalog.ACTIVATIONS_QUEUE, "retain_days = 0", "retain_days = 1"),
                (work_catalog.ABORTS_QUEUE, "retain_days = 0", "retain_last = 1"),
                (work_catalog.RETIREMENTS_QUEUE, 'expire_with_ref_targets = ["work_catalog"]', '')):
            start = text.index(f"[queues.{queue}]")
            changed = text[:start] + text[start:].replace(old, new, 1)
            self.assertNotEqual(text, changed)
            self.file.write_text(changed)
            load(self.file)
            requests = [dict(CREATE, idempotency_key="two"), dict(action="discover")]
            if queue == "work":
                requests.append(dict(action="doing", item=seed["item"], expected_rev=1))
            for request in requests:
                if queue != "work" and request.get("action") == "create":
                    # Creation no longer writes the catalog queues; the
                    # following discovery request still checks their policy.
                    self.call(**request)
                    continue
                with self.subTest(queue=queue, request=request), self.assertRaises(Denied):
                    self.call(**request)
            self.assertEqual(messages(), before)

    def enable_reopen(self, *, attest=True):
        text = self.file.read_text()
        if '"work_items_reopen"' not in text:
            text = text.replace('"work_items_transition"', '"work_items_transition", "work_items_reopen"')
        text = text.replace('reopen_roles = []', 'reopen_roles = ["worker"]')
        if attest:
            text = text.replace('# reporter = "holder_attestation_v1"', 'worker = "holder_attestation_v1"')
        self.file.write_text(text)
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        self.ctx = self.context()

    def test_reopen_success_clears_and_reactivates(self):
        self.install()
        self.enable_reopen(attest=False)
        snapshots = self.project.snapshots
        first = snapshots.get()
        verified = snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                    state="", run="next", outcome="wait", summary="Next",
                                    verification=dict(passed=True, code_digest=first["code_digest"]))
        snapshots.publish(verified)
        seed = self.apply(**dict(CREATE, scope="original"))
        item = seed["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        self.apply(action="bind", item=item, expected_rev=2, snapshot_id=verified["id"])
        done = self.apply(action="done", item=item, expected_rev=3, snapshot_id=verified["id"], reason="ready")
        self.assertEqual((done["status"], done["rev"]), ("done", 4))
        # Closed work is retired from the advisory catalog.
        self.assertEqual((self.catalog()["active"], self.catalog()["stale"]), ([], []))
        reopen = dict(action="reopen", item=item, expected_rev=4, reason="recheck")
        before = self.messages()
        result = self.apply(**reopen)
        self.assertEqual((result["status"], result["rev"]), ("open", 5))
        rows = self.messages()
        self.assertEqual(len(rows), len(before) + 1)
        self.assertEqual(rows[-1]["refs"], [before[-1]["id"]])
        body = rows[-1]["body"]
        self.assertEqual((body["status"], body["rev"], body["reason"]), ("open", 5, "recheck"))
        self.assertNotIn("holder", body)
        self.assertNotIn("snapshot", body)
        self.assertNotIn("wait", body)
        self.assertNotIn("proof", body)
        self.assertNotIn("proof_bundle", body)
        self.assertEqual((body.get("scope"), body.get("title")), ("original", "Test"))
        self.assertEqual(body.get("delivery_schema"), 1)
        self.assertEqual(work_replay.delivery_value(body), None)
        current = self.thread(item)["item"]
        self.assertEqual((current["status"], current["rev"], current.get("holder")), ("open", 5, None))
        self.assertNotIn("snapshot", current)
        self.assertNotIn("proof", current)
        self.assertNotIn("wait", current)
        self.assertEqual(current.get("scope"), "original")
        # Advisory catalog is active again with the reopened tail.
        catalog = self.catalog()
        self.assertEqual([row["item"] for row in catalog["active"]], [item])
        self.assertEqual(catalog["active"][0]["tail_event"], result["event"])
        self.assertEqual((catalog["stale"], catalog["incomplete"]), ([], []))
        # Deterministic retry returns the committed event without a new append.
        self.assertEqual(self.apply(**reopen), result)
        self.assertEqual(self.call(**reopen), result)
        self.assertEqual(self.messages(), rows)
        # A changed reason conflicts instead of reusing the committed event.
        with self.assertRaises(ValueError):
            self.apply(**dict(reopen, reason="different"))

    def done_item(self, store, key):
        seed = store.create(actor="worker", idempotency_key=key, title="Produce")["record"]["work_item"]
        doing = store.transition(seed["id"], expected_rev=seed["rev"], status="doing", actor="worker")
        return store.transition(doing["id"], expected_rev=doing["rev"], status="done",
                                actor="worker", evidence={"statement": "proved"})

    def test_reopen_produce_mode_builds_the_native_record_without_appending(self):
        from mizu.protocol import validate
        from mizu_development import lifecycle
        self.install()
        self.enable_reopen()
        done = self.done_item(self.project.work_items, "produce")
        context = dict(project_root=str(self.project.root), config_file=str(self.file),
                       project=self.project.name, role="worker", run_id=self.ctx.run_dir.name)
        request = dict(action="reopen", item=done["id"], expected_rev=done["rev"],
                       reason=" recheck ", previous=done)
        before = self.messages()
        response = work_action.main(dict(context=context, request=request))
        self.assertEqual((response["item"], response["rev"], response["status"]),
                         (done["id"], done["rev"] + 1, "open"))
        self.assertEqual(response["record"], lifecycle.reopen(done, "worker", " recheck "))
        self.assertEqual(self.messages(), before)
        validate(response, self.config.drivers["work_action"].tool.response_schema)
        for bad in (dict(request, previous={**done, "status": "doing"}),
                    dict(request, reason=""), dict(request, expected_rev=done["rev"] - 1),
                    dict(request, item="wi_" + "0" * 32)):
            with self.subTest(bad=bad), self.assertRaises((Denied, ValueError)):
                work_action.main(dict(context=context, request=bad))
        self.assertEqual(self.messages(), before)

    def test_transition_produce_mode_builds_the_native_record_without_appending(self):
        from mizu.protocol import validate
        from mizu_development import lifecycle
        self.install()
        seed = self.project.work_items.create(
            actor="worker", idempotency_key="produce-transition",
            title="Produce")["record"]["work_item"]
        context = dict(project_root=str(self.project.root), config_file=str(self.file),
                       project=self.project.name, role="worker", run_id=self.ctx.run_dir.name)
        request = dict(action="transition", item=seed["id"], expected_rev=seed["rev"],
                       status="doing", reason=" start ", previous=seed)
        before = self.messages()
        response = work_action.main(dict(context=context, request=request))
        expected = lifecycle.manual_plan(seed, status="doing", actor="worker", reason=" start ")
        self.assertEqual(response, {"item": seed["id"], "rev": seed["rev"] + 1,
                                    "status": "doing", "record": expected})
        self.assertEqual(self.messages(), before)
        validate(response, self.config.drivers["work_action"].tool.response_schema)
        for bad in (dict(request, previous={**seed, "rev": seed["rev"] + 1}),
                    dict(request, item="wi_" + "0" * 32),
                    dict(request, expected_rev=seed["rev"] - 1),
                    dict(request, status="reopen")):
            with self.subTest(bad=bad), self.assertRaises((Denied, ValueError)):
                work_action.main(dict(context=context, request=bad))
        self.assertEqual(self.messages(), before)

    def test_native_reopen_uses_the_configured_writer(self):
        self.install()
        text = self.file.read_text().replace('source = "work_history"',
                                             'source = "work_history"\nwriter = "work_action"', 1)
        self.file.write_text(text)
        self.enable_reopen()
        store = self.project.work_items
        done = self.done_item(store, "native-produce")
        before = self.messages()
        produced = []
        original = work_action.produce_reopen

        def produce(request, actor):
            produced.append(request["item"])
            return original(request, actor)

        with patch.object(work_action, "produce_reopen", produce):
            result = self.ctx.handle("work_items_reopen", {
                "id": done["id"], "expected_rev": done["rev"], "reason": "recheck"})
        self.assertEqual(produced, [done["id"]])
        self.assertEqual((result["status"], result["rev"]), ("open", done["rev"] + 1))
        self.assertEqual(store.current(done["id"])["status"], "open")
        # The writer produced the record; the host appended it to work_history only.
        self.assertEqual(self.messages(), before)

    def test_reopen_interrupted_retirement_converges(self):
        # Interrupted retirement after done must not strand the old candidate:
        # the next reopen retires it first, then reactivates exactly once via
        # ordered chunks -> candidate -> work -> cleanup.
        self.install()
        self.enable_reopen(attest=True)
        item = self.apply(**CREATE)["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        store = self.project.kernel_queues
        remove = store.remove

        def interrupt_cleanup(key, actor):
            if store.message(key, actor)["queue"] == work_catalog.ACTIVATIONS_QUEUE:
                raise InterruptedError
            return remove(key, actor)

        with patch.object(store, "remove", side_effect=InterruptedError), self.assertRaises(InterruptedError):
            self.apply(action="done", item=item, expected_rev=2, evidence=dict(statement="checked"))
        self.assertEqual([row["item"] for row in self.catalog()["stale"]], [item])
        reopen = dict(action="reopen", item=item, expected_rev=3, reason="recheck")
        with patch.object(store, "remove", interrupt_cleanup), self.assertRaises(InterruptedError):
            self.apply(**reopen)
        self.assertEqual(self.thread(item)["item"]["status"], "open")
        # No visibility gap: the candidate is already discoverable before cleanup.
        catalog = self.catalog()
        self.assertEqual([row["item"] for row in catalog["active"]], [item])
        self.assertEqual((catalog["stale"], catalog["incomplete"]), ([], []))
        work_event = self.thread(item)["events"][-1][0]["id"]
        self.assertEqual(catalog["active"][0]["tail_event"], work_event)
        # Revoked authority must not repair the catalog on retry.
        rows = self.messages()
        text = self.file.read_text()
        self.file.write_text(text.replace('reopen_roles = ["worker"]', 'reopen_roles = []'))
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        with self.assertRaises(Denied):
            self.apply(**reopen)
        self.assertEqual(self.messages(), rows)
        self.enable_reopen(attest=True)
        # Exact retry when open finishes only the verified cleanup.
        result = self.apply(**reopen)
        self.assertEqual((result["status"], result["rev"]), ("open", 4))
        self.assertEqual(result["event"], work_event)
        catalog = self.catalog()
        self.assertEqual([row["tail_event"] for row in catalog["active"]], [result["event"]])
        self.assertEqual((catalog["stale"], catalog["incomplete"]), ([], []))
        self.assertEqual(self.messages(), rows)

    def test_reopen_partial_intent_and_successor_cleanup(self):
        self.install()
        self.enable_reopen()
        key = "a" * 32
        pair = self.smoke_pair(key)
        item = self.apply(**CREATE, smoke_refs=[key])["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        close = dict(action="done", item=item, expected_rev=2, evidence=dict(statement="checked"))
        self.apply(**close)
        reopen = dict(action="reopen", item=item, expected_rev=3, reason="recheck")
        store = self.project.kernel_queues
        append = store.append

        def interrupt_chunk(**kwargs):
            append(**kwargs)
            raise InterruptedError

        def interrupt_work(queue, *args, **kwargs):
            if queue == "work":
                raise InterruptedError
            return append(queue, *args, **kwargs)

        with patch.object(work_catalog, "CHUNK_CHARS", 256):
            with patch.object(store, "append", interrupt_chunk), self.assertRaises(InterruptedError):
                self.apply(**reopen)
            with self.assertRaises(work_records.ConversionError):
                self.apply(**dict(reopen, reason="changed"))
            with patch.object(store, "append", interrupt_work), self.assertRaises(InterruptedError):
                self.apply(**reopen)
            # A close retry cannot execute the staged work. A reopen retry
            # still requires the inherited smoke pair before committing it.
            with self.assertRaises(work_records.ConversionError):
                self.apply(**close)
            shutil.rmtree(pair)
            with self.assertRaises(Denied):
                self.apply(**reopen)
            self.assertEqual(self.thread(item)["item"]["status"], "done")
            self.smoke_pair(key)
            with patch.object(store, "remove", side_effect=InterruptedError), self.assertRaises(InterruptedError):
                self.apply(**reopen)
            self.assertEqual(self.thread(item)["item"]["smoke_refs"], [key])
            # No reopen retry: a successor must remain visible and be able
            # to close over the committed generation's outstanding chunks.
            doing = self.apply(action="doing", item=item, expected_rev=4)
            self.assertEqual([row["tail_event"] for row in self.catalog()["active"]], [doing["event"]])
            self.apply(**dict(close, expected_rev=5))
            chunks = store.read(work_catalog.ACTIVATIONS_QUEUE, "host", cursor=0)["messages"]
            self.assertTrue(all("removed" in row for row in chunks))
            self.assertFalse(self.catalog()["stale"])

    def test_reopen_refusals(self):
        self.install()
        self.enable_reopen(attest=True)
        seed = self.apply(**CREATE)
        item = seed["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        self.apply(action="done", item=item, expected_rev=2, evidence=dict(statement="checked"))
        reopen = dict(action="reopen", item=item, expected_rev=3, reason="recheck")
        # Operator gates mirror native work_items.reopen.
        text = self.file.read_text()
        self.file.write_text(text.replace(', "work_items_reopen"', ""))
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        with self.assertRaises(Denied):
            self.apply(**reopen)
        self.file.write_text(text.replace('reopen_roles = ["worker"]', "reopen_roles = []"))
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)
        with self.assertRaises(Denied):
            self.apply(**reopen)
        self.enable_reopen(attest=True)
        other = self.apply(**dict(CREATE, idempotency_key="other"))["item"]
        rows = self.messages()
        # Non-done items cannot reopen.
        with self.assertRaises(work_records.ConversionError):
            self.apply(action="reopen", item=other, expected_rev=1, reason="recheck")
        # Wrong revision is stale.
        with self.assertRaises(ValueError):
            self.apply(action="reopen", item=item, expected_rev=2, reason="recheck")
        # Reason must be nonblank 1-4000 chars and not reserved.
        for bad in ("", "   ", "x" * 4001, "\x00bad"):
            with self.subTest(reason=repr(bad)[:20]), self.assertRaises(work_records.ConversionError):
                self.apply(action="reopen", item=item, expected_rev=3, reason=bad)
        for marker in work_records.RESERVED_TRANSITION_REASONS:
            with self.subTest(marker=marker), self.assertRaises(work_records.ConversionError):
                self.apply(action="reopen", item=item, expected_rev=3, reason=marker)
        self.assertEqual(self.messages(), rows)
        # Revision headroom mirrors native MAX_REOPEN_REV.
        previous = dict(item=item, title="Test", kind="completion", status="done", rev=work_replay.MAX_REOPEN_REV + 1,
                        proof="a" * 64, proof_bundle="{}", scope="s")
        with self.assertRaises(work_records.ConversionError):
            work_writer.append_reopen(self.project.kernel_queues, work_records.declaration(), previous=previous,
                                      previous_event_id=work_writer._message_id(item, previous["rev"], "transition"),
                                      expected_rev=previous["rev"], actor="worker", reason="recheck")
        # Success still works after refusals and preserves smoke refs.
        key = "a" * 32
        pair = self.smoke_pair(key)
        smoked = self.apply(**dict(CREATE, idempotency_key="smoked", smoke_refs=[key]))
        smoked_item = smoked["item"]
        self.apply(action="doing", item=smoked_item, expected_rev=1)
        self.apply(action="done", item=smoked_item, expected_rev=2, evidence=dict(statement="ok"))
        self.apply(action="reopen", item=smoked_item, expected_rev=3, reason="recheck")
        self.assertEqual(self.thread(smoked_item)["item"].get("smoke_refs"), [key])
        active_items = {row["item"] for row in self.catalog()["active"]}
        self.assertIn(smoked_item, active_items)
        self.assertIn(other, active_items)
        # Inherited live pins still require their pairs after reopen.
        shutil.rmtree(pair)
        with self.assertRaises(Denied):
            self.apply(action="doing", item=smoked_item, expected_rev=4)

    def install_open_requests(self):
        policy = (DEV / "queues.toml").read_text()
        fragment = policy[policy.index("[queues.work_open_requests]"):policy.index("[queues.work_wait_results]")]
        self.file.write_text(self.file.read_text() + fragment)
        self.install()

    def open_thread(self, item):
        return work_view.project_thread(
            lambda args: query_queue(self.project.kernel_queues, actor="role:worker", **args),
            item, work_records.declaration(),
            snapshot_lookup=self.project.snapshots.binding,
            message_lookup=work_action.catalog_lookup(self.project.kernel_queues))

    def blocked_code_change(self):
        self.install(slots=1)
        item = self.apply(**dict(CREATE, idempotency_key="code"))["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        blocked = self.apply(action="blocked", item=item, expected_rev=2, code_change=True)
        return item, dict(item=item, expected_rev=3, expected_event=blocked["event"])

    def assert_refused(self, request):
        before = self.messages()
        with self.assertRaises(Denied):
            self.call(**request)
        self.assertEqual(self.messages(), before)

    def changed_snapshot(self):
        snapshots = self.project.snapshots
        (self.project.workspace / "app.py").write_text("VALUE = 4\n")
        return snapshots.create(snapshots.capture_files(self.project.workspace), goal="Goal",
                                state="", run="update", outcome="wait", summary="Update", verification=None)

    def test_installed_blocked_code_change_resume(self):
        item, resolve = self.blocked_code_change()
        resume = dict(resolve, action="doing", reason="continue review")
        stale = dict(resume, expected_event=work_writer._message_id(item, 2, "transition"))
        self.assert_refused(stale)
        filler = self.create()["item"]
        self.call(action="doing", item=filler, expected_rev=1)
        self.assert_refused(resume)
        self.call(action="dropped", item=filler, expected_rev=2, reason="free")
        resumed = self.call(**resume)
        self.assertEqual((resumed["status"], resumed["rev"]), ("doing", 4))
        rows = self.messages()
        self.assertEqual(rows[-1]["refs"], [resume["expected_event"]])
        self.assertFalse({"wait", "proof", "proof_bundle", "snapshot"}.intersection(rows[-1]["body"]))
        self.project.snapshots.publish(self.changed_snapshot())
        current = self.call(action="read", item=item)
        self.assertEqual(current["event"], resumed["event"])
        self.assertNotIn("wait", current)
        self.assert_refused(stale)
        self.assert_refused(resume)
        self.assertEqual(self.messages(), rows)

    def test_installed_due_code_change_resume(self):
        item, resolve = self.blocked_code_change()
        self.project.snapshots.publish(self.changed_snapshot())
        resumed = self.call(**dict(resolve, action="doing", reason="continue review"))
        self.assertEqual(resumed["status"], "doing")
        self.assertNotIn("proof_bundle", self.messages()[-1]["body"])

    def test_open_request_marked_and_unmarked_via_installed_writer(self):
        self.install_open_requests()
        store = self.project.kernel_queues
        seed = self.apply(**CREATE)
        item = seed["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        self.apply(action="blocked", item=item, expected_rev=2, code_change=True)
        request_id = "ab" * 16
        store.append(work_open_requests.REQUESTS,
                     work_open_requests.request_body(item, 3, "please reopen"),
                     "operator", id=request_id)
        with self.assertRaises(Denied):
            self.call(action="open_request", request_id=request_id)
        self.assertTrue(migration.migrate(store))
        direct = self.apply(action="open_request", request_id=request_id)
        self.assertEqual(direct["outcome"], "opened")
        self.assertEqual((direct["item"], direct["rev"], direct["status"]), (item, 4, "open"))
        self.assertEqual(direct["event"], direct["transition"])
        thread = self.open_thread(item)
        self.assertEqual((thread["item"]["rev"], thread["item"]["status"]), (4, "open"))
        result = store.message(work_open_requests.result_id(request_id), "role:worker")
        self.assertEqual(result["body"]["outcome"], "opened")
        again = self.call(action="open_request", request_id=request_id)
        self.assertEqual(again, direct)
        with self.assertRaisesRegex(work_records.ConversionError, "previous event"):
            work_writer.append_transition(store, work_records.declaration(), previous=thread["item"],
                                          previous_event_id="f" * 32, expected_rev=4,
                                          actor="worker", status="doing")
        self.apply(action="dropped", item=item, expected_rev=4, reason="closed")
        self.assertEqual(self.apply(action="open_request", request_id=request_id), direct)
        self.assertEqual(self.apply(action="read", item=item, event=direct["event"])["status"], "open")
        write_json(self.project.root / "smoke-ownership.json", {"version": 1, "provider": "catalog"})
        self.lock_work_queue()
        key = "cd" * 16
        pair = self.smoke_pair(key)
        smoked = self.apply(**dict(CREATE, idempotency_key="smoked", smoke_refs=[key]))["item"]
        self.apply(action="doing", item=smoked, expected_rev=1)
        self.apply(action="blocked", item=smoked, expected_rev=2, code_change=True)
        marked_id = "ef" * 16
        store.append(work_open_requests.REQUESTS,
                     work_open_requests.request_body(smoked, 3, "marked reopen"),
                     "operator", id=marked_id)
        shutil.rmtree(pair)
        with self.assertRaises(Denied):
            self.apply(action="open_request", request_id=marked_id)
        self.smoke_pair(key)
        marked = self.call(action="open_request", request_id=marked_id)
        self.assertEqual(marked["outcome"], "opened")
        self.assertEqual(self.open_thread(smoked)["item"].get("smoke_refs"), [key])

    def test_open_request_negative_and_recovery(self):
        self.install_open_requests()
        store = self.project.kernel_queues
        self.assertTrue(migration.migrate(store))
        seed = self.apply(**CREATE)
        item = seed["item"]
        self.apply(action="doing", item=item, expected_rev=1)
        self.apply(action="blocked", item=item, expected_rev=2, code_change=True)
        request_id = "11" * 16
        store.append(work_open_requests.REQUESTS,
                     work_open_requests.request_body(item, 3, "please reopen"),
                     "operator", id=request_id)
        with self.assertRaises(ValueError):
            work_action.apply(store, work_records.declaration(), "operator",
                              {"action": "open_request", "request_id": request_id},
                              snapshots=self.project.snapshots, config=self.config)
        for bad in ({"action": "open_request"}, {"action": "open_request", "request_id": request_id, "item": item},
                    {"action": "open_request", "request": request_id},
                    {"action": "open_request", "request_id": request_id, "reason": "extra"}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.apply(**bad)
        with self.assertRaises(ValueError):
            self.apply(action="open_request", request_id="22" * 16)
        with self.assertRaises(work_records.ConversionError):
            self.apply(action="open_request", request_id="short")
        store.remove(request_id, "operator")
        with self.assertRaises((ValueError, Denied, work_records.ConversionError)):
            self.apply(action="open_request", request_id=request_id)
        # An occupied result id is never an empty slot, even without a readable body.
        conflict = "33" * 16
        slot = work_open_requests.result_id(conflict)
        body = work_open_requests.request_body(item, 3, "conflict")
        store.append(work_open_requests.REQUESTS, body, "operator", id=conflict)
        store.append(work_open_requests.REQUESTS, body, "operator", id=slot)
        before = self.messages()
        with self.assertRaises(work_records.ConversionError):
            self.apply(action="open_request", request_id=conflict)
        store.remove(slot, "operator")
        with self.assertRaises(work_records.ConversionError):
            self.apply(action="open_request", request_id=conflict)
        self.assertEqual(self.messages(), before)
        stale_req = "44" * 16
        store.append(work_open_requests.REQUESTS,
                     work_open_requests.request_body(item, 9, "wrong rev"),
                     "operator", id=stale_req)
        stale = self.apply(action="open_request", request_id=stale_req)
        self.assertEqual(stale["outcome"], "stale")
        self.assertEqual(stale["observed_rev"], 3)
        missing_req = "55" * 16
        missing_item = "wi_" + "ee" * 16
        store.append(work_open_requests.REQUESTS,
                     work_open_requests.request_body(missing_item, 1, "absent"),
                     "operator", id=missing_req)
        missing = self.apply(action="open_request", request_id=missing_req)
        self.assertEqual(missing["outcome"], "missing")
        key = "66" * 16
        store.append(work_open_requests.REQUESTS,
                     work_open_requests.request_body(item, 3, work_records.WAIT_RESOLUTION_REASON),
                     "operator", id=key)
        results = work_open_requests.RESULTS
        grant, append = store._grant, store.append

        def deny_result(queue, actor, *, write):
            if queue == results and write:
                raise Denied("no result write")
            return grant(queue, actor, write=write)

        before = self.messages()
        message = store.message

        def unavailable(identifier, actor):
            if identifier == work_open_requests.result_id(key):
                raise Denied("Message is not due yet")
            return message(identifier, actor)

        with patch.object(store, "message", side_effect=unavailable), self.assertRaises(Denied):
            self.apply(action="open_request", request_id=key)
        with patch.object(store, "_grant", side_effect=deny_result), self.assertRaises(Denied):
            self.apply(action="open_request", request_id=key)
        self.assertEqual(self.messages(), before)

        def interrupt(queue, *args, **kwargs):
            if queue == results:
                raise Busy("interrupted")
            return append(queue, *args, **kwargs)

        with patch.object(store, "append", side_effect=interrupt), self.assertRaises(Busy):
            self.apply(action="open_request", request_id=key)
        transition = self.apply(action="read", item=item)["event"]
        self.apply(action="doing", item=item, expected_rev=4)
        exact = self.apply(action="open_request", request_id=key)
        self.assertEqual(exact["outcome"], "opened")
        self.assertEqual(exact["transition"], transition)
        self.assertEqual(self.apply(action="open_request", request_id=key), exact)
