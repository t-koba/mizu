"""Bounded exhaustion recovery in disposable stores; no deployment or live ledger."""
import concurrent.futures
import copy
import dataclasses
import hashlib
import os
from unittest.mock import patch

from support import seed_pair
from support import (Fixture, corrupt_history_record, fill_history, forget_work_view, history_message_path,
                     history_record, remove_history_message)
from mizu_development import closed_pages, lifecycle, open_pages, work_notices
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.storage import audit
from mizu_development.work_history import MAX_REVISIONS
from mizu_development.work_queue_store import QueueWorkStore


class RetirementTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.seed = self.store.create(
            idempotency_key="exhaustion", title="Bounded lifecycle", actor="worker",
            origin="0" * 32, scope="Keep accepted scope",
            description="Retain immutable description")["record"]["work_item"]
        self.item_id = self.seed["id"]
        self.directory = history_message_path(self.project, self.item_id, 1).parent

    def retirement(self):
        return history_record(self.project, self.item_id, 257)

    def change(self, status="dropped", expected_rev=None, **kwargs):
        if expected_rev is None:
            expected_rev = MAX_REVISIONS
        return self.store.transition(self.item_id, expected_rev=expected_rev, status=status,
                                     actor=kwargs.pop("actor", "worker"),
                                     reason=kwargs.pop("reason", "Retire exhausted tracking; not completion"),
                                     **kwargs)

    def exhaust(self, *, blocked=False, smoke_refs=None, source_refs=None, revisions=None):
        if revisions is None:
            revisions = MAX_REVISIONS
        # Bulk-write valid ordinary history, then exercise the selected final CAS.
        first = self.change("doing", expected_rev=1, smoke_refs=smoke_refs, source_refs=source_refs)
        if smoke_refs:
            self.assertEqual(first["smoke_refs"], smoke_refs)
        snapshot = self.project.snapshots.get()
        template = self.change("doing", expected_rev=2, snapshot_id=snapshot["id"])
        if smoke_refs:
            self.assertEqual(template["smoke_refs"], smoke_refs)
        fill_history(self.project.work_items, template, revisions)
        if blocked:
            self.last = self.change("blocked", expected_rev=revisions - 1,
                                    wait={"kind": "code_change"})
        else:
            self.last = self.change("doing", expected_rev=revisions - 1,
                                    snapshot_id=snapshot["id"])
        self.assertEqual(self.last["rev"], revisions)
        self.assertEqual(self.store.get(self.item_id), self.last)
        self.assertIsNone(self.retirement())
        return self.last

    def test_handoff_refuses_retirement(self):
        self.exhaust()
        (self.project.root / "smoke-ownership.json").touch()
        with self.assertRaisesRegex(Denied, "Smoke ownership marker"):
            self.change()
        self.assertIsNone(self.retirement())

    def test_retirement_reason_character_edges(self):
        request = lifecycle.retirement_request
        for reason in ("x", "r" * 4000):
            record = request(self.item_id, MAX_REVISIONS, "dropped", "worker", reason)
            self.assertEqual(record["reason"], reason)
        for reason in ("", " " * 4000, "r" * 4001):
            with self.subTest(length=len(reason)), self.assertRaises(Denied):
                request(self.item_id, MAX_REVISIONS, "dropped", "worker", reason)

    def tree(self):
        return {p.name: p.read_bytes() for p in self.directory.iterdir()}

    def test_boundary_history_projection_independent_hold_and_terminal_event(self):
        self.exhaust()
        other = self.store.create(idempotency_key="next", title="Next work", actor="worker")["record"]["work_item"]
        claimed = self.store.transition(other["id"], expected_rev=1, status="doing", actor="worker")
        before = self.tree()
        with patch.object(work_notices, "committing", wraps=work_notices.committing) as wake:
            retired = self.change(reason="  Retire exhausted tracking; not completion  ")
        wake.assert_called_once_with(self.project.work_items, self.last, retired)
        self.assertEqual(retired["status"], "dropped")
        self.assertEqual(retired["rev"], MAX_REVISIONS)
        self.assertIsNone(retired["holder"])
        self.assertIsNone(retired["wait"])
        for field in ("origin", "scope", "delivery", "description", "title", "created_at"):
            self.assertEqual(retired[field], self.last[field])
        after = self.tree()
        terminal_path = history_message_path(self.project, self.item_id, 257)
        self.assertEqual({k: v for k, v in after.items() if k != terminal_path.name}, before)
        self.assertEqual(self.store.get(self.item_id), retired)
        terminal = self.retirement()
        expected_hash = hashlib.sha256()
        for record in [self.seed] + [history_record(self.project, self.item_id, rev) for rev in range(2, 257)]:
            expected_hash.update(canonical(record) + b"\n")
        self.assertEqual(terminal["chain_sha256"], expected_hash.hexdigest())
        self.assertEqual(terminal["request_sha256"], digest(canonical(terminal["request"])))
        history = []
        cursor = 0
        while True:
            page = self.store.explain(self.item_id, after_rev=cursor, limit=100)
            self.assertEqual(page["retirement"], terminal)
            self.assertEqual(page["history_total"], 256)
            self.assertEqual(page["item"], retired)
            self.assertIsNone(page["doing_since"])
            history.extend(page["history"])
            if page["next_cursor"] is None:
                break
            cursor = page["next_cursor"]
        self.assertEqual([r["rev"] for r in history], list(range(1, 257)))
        self.assertEqual(history[-1], self.last)
        self.assertEqual(self.store.explain(self.item_id, after_rev=256)["history"], [])
        for page in (self.store.page_open(), open_pages.page(self.store, cursor=None, limit=25, readonly=True), open_pages.page_ready(self.store)):
            self.assertNotIn(self.item_id, [r["id"] for r in page["items"]])
        self.assertEqual(closed_pages.page_readonly(self.store, limit=10)["items"][0]["id"], self.item_id)
        self.assertEqual(closed_pages.page_readonly(self.store, limit=10)["total"], 1)
        self.assertEqual(self.store.get(other["id"]), claimed)
        self.assertEqual(claimed["holder"], "worker")

    def test_exact_retry_and_concurrent_conflicts_are_immutable(self):
        self.exhaust()
        # A response may be lost after the exclusive publication has committed.
        original_write = QueueWorkStore._append_history
        def uncertain(*args, **kwargs):
            original_write(self.project.work_items, *args, **kwargs)
            raise OSError("response lost")
        with patch.object(self.project.work_items, "_append_history", side_effect=uncertain):
            with self.assertRaisesRegex(OSError, "response lost"):
                self.change()
        frozen = self.tree()
        expected = self.store.get(self.item_id)
        with patch.object(self.project.work_items, "_append_history", side_effect=AssertionError("retry wrote")), \
                patch.object(work_notices, "committing", side_effect=AssertionError("retry woke")):
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                results = list(pool.map(lambda _: self.change(), range(3)))
        self.assertTrue(all(r == expected for r in results))
        for changes in ({"reason": "Different"}, {"actor": "reviewer"}, {"expected_rev": 255},
                        {"status": "done"}, {"status": "open"}, {"status": "doing"},
                        {"scope": self.last["scope"]}, {"smoke_refs": []}, {"reason": None}):
            with self.subTest(changes=changes), self.assertRaises(Denied):
                self.change(**changes)
        self.assertEqual(self.tree(), frozen)

    def test_concurrent_first_writers_have_one_winner(self):
        self.exhaust()
        def attempt(reason):
            try:
                return self.change(reason=reason)
            except Denied:
                return None
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(attempt, ["Retire A; not completion", "Retire B; not completion"]))
        self.assertEqual(sum(r is not None for r in results), 1)
        winner = next(r for r in results if r)
        self.assertEqual(self.change(reason=winner["reason"]), winner)
        self.assertEqual(self.retirement()["request"]["reason"], winner["reason"])

    def test_blocked_retirement_clears_wait_and_hold(self):
        self.exhaust(blocked=True)
        self.assertIsNotNone(self.last["wait"])
        retired = self.change()
        self.assertIsNone(retired["wait"])
        self.assertIsNone(retired["holder"])
        self.assertFalse(open_pages.page(self.store, cursor=None, limit=25, readonly=True)["items"])

    def test_runtime_grant_and_actor_binding(self):
        self.exhaust()
        ctx = self.context("worker")
        args = {"id": self.item_id, "expected_rev": 256, "status": "dropped", "reason": "Not completion"}
        with self.assertRaises(Denied):
            ctx.handle("work_items_transition", {**args, "actor": "reviewer"})
        role = ctx.role
        ctx.role = dataclasses.replace(role, capabilities=tuple(c for c in role.capabilities
                                                              if c != "work_items_transition"))
        with self.assertRaisesRegex(Denied, "no capability"):
            ctx.handle("work_items_transition", args)
        self.assertIsNone(self.retirement())
        ctx.role = role
        self.assertEqual(ctx.handle("work_items_transition", args)["actor"], "worker")

    def assert_invalid_readonly(self):
        forget_work_view(self.project.root)  # Only a rebuild reads the retired history.
        frozen = self.tree()
        with patch("os.unlink", side_effect=AssertionError("read-only recovery")), \
                patch("mizu.kernel.queues.atomic_write", side_effect=AssertionError("read-only write")):
            for read in (lambda: list(self.store._iter_chain(self.item_id)),
                         lambda: open_pages.page(self.store, cursor=None, limit=25, readonly=True), lambda: closed_pages.page_readonly(self.store)):
                with self.assertRaises(Denied):
                    read()
            self.assertEqual(audit(self.project)["work_item_events_skipped"], 1)
        self.assertEqual(self.tree(), frozen)
        with self.assertRaises(Denied):
            self.change()
        self.assertEqual(self.tree(), frozen)

    @patch("mizu_development.work_history.MAX_REVISIONS", 4)
    @patch("mizu_development.work_queue_store.MAX_REVISIONS", 4)
    @patch(f"{__name__}.MAX_REVISIONS", 4)
    def test_malformed_retirements_and_wrong_or_gapped_chains_fail_closed(self):
        self.exhaust()
        self.change()
        cold = open_pages.page_ready(self.store)
        self.assertEqual(open_pages.page_ready(self.store), cold)
        original = self.retirement()
        mutations = [{}, {**original, "schema": True}, {**original, "schema": 2},
                     {**original, "chain_sha256": "0" * 64},
                     {**original, "request_sha256": "0" * 64},
                     {**original, "created_at": "yesterday"},
                     {**original, "extra": "not allowed"}]
        for field, value in (("id", "wi_" + "0" * 32), ("expected_rev", 255),
                             ("status", "done"), ("actor", "Not an actor"), ("reason", ""),
                             ("reason", " Not normalized ")):
            record = copy.deepcopy(original)
            record["request"][field] = value
            record["request_sha256"] = digest(canonical(record["request"]))
            mutations.append(record)
        for index, record in enumerate(mutations):
            with self.subTest(record=record):
                corrupt_history_record(self.project, self.item_id, 257, record=record)
                # Cover all reader, transition and audit routes once; each other
                # mutation still fails a public read of the full 256-event chain.
                if index == 0:
                    self.assert_invalid_readonly()
                with self.assertRaises(Denied):
                    open_pages.page_ready(self.store)
        corrupt_history_record(self.project, self.item_id, 257, raw='{"schema":')
        with self.assertRaises(Denied):
            open_pages.page_ready(self.store)
        corrupt_history_record(self.project, self.item_id, 257, record=original)
        open_pages.page_ready(self.store)  # Warm the exact retirement chain hash again.
        changed_path = history_message_path(self.project, self.item_id, 4)
        saved = changed_path.read_bytes()
        record = history_record(self.project, self.item_id, 4)
        record["reason"] = "Otherwise valid, but not the chain retired"
        corrupt_history_record(self.project, self.item_id, 4, record=record)
        self.assert_invalid_readonly()
        with self.assertRaises(Denied):
            open_pages.page_ready(self.store)
        changed_path.write_bytes(saved)
        forget_work_view(self.project.root)
        open_pages.page_ready(self.store)
        changed_path.unlink()
        self.assert_invalid_readonly()
        with self.assertRaises(Denied):
            open_pages.page_ready(self.store)
        changed_path.write_bytes(saved)
        forget_work_view(self.project.root)
        self.assertEqual(self.store.get(self.item_id)["status"], "dropped")
        self.assertEqual(audit(self.project)["work_item_events_skipped"], 0)
        open_pages.page_ready(self.store)
        remove_history_message(self.project, self.item_id, 257)
        # Missing committed retirement is damage, not a return to ready work.
        with self.assertRaises(Denied):
            open_pages.page_ready(self.store)

    def test_early_retirement_message_cannot_be_ignored(self):
        from mizu.kernel import QueueStore
        from mizu_development.work_history import HISTORY_QUEUE, history_id
        early = {"schema": 1,
                 "request": {"id": self.item_id, "expected_rev": 256, "status": "dropped",
                             "actor": "worker", "reason": "Not completion"},
                 "chain_sha256": digest(canonical(self.seed) + b"\n"),
                 "created_at": self.seed["updated_at"]}
        early["request_sha256"] = digest(canonical(early["request"]))
        QueueStore(self.project.root, self.store.queues).append(
            HISTORY_QUEUE, {"item": self.item_id, "ordinal": 257, "record": canonical(early).decode()},
            actor="host", id=history_id(self.item_id, 257), refs=[history_id(self.item_id, 1)])
        forget_work_view(self.project.root)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        with self.assertRaises(Denied):
            self.change("doing", expected_rev=1)

    def test_only_exhausted_nonterminal_chains_can_retire(self):
        with self.assertRaises(Denied):
            self.change()  # Actual current revision is still 1, not 256.
        self.assertIsNone(self.retirement())
        self.exhaust()
        # Neither arbitrary continuation nor completion is an exhaustion escape.
        for changes in ({"status": "done"}, {"status": "open"}, {"status": "blocked"},
                        {"reason": " "}, {"reason": "x" * 4001}, {"expected_rev": 257},
                        {"wait": {"kind": "code_change"}},
                        {"snapshot_id": self.project.snapshots.get()["id"]}):
            with self.subTest(changes=changes), self.assertRaises(Denied):
                self.change(**changes)
        self.assertIsNone(self.retirement())
        # A terminal ordinary revision at the boundary is already closed, and
        # cannot gain another terminal event or bypass completion verification.
        terminal = {**self.last, "status": "dropped", "holder": None,
                    "delivery": history_record(self.project, self.item_id, 255)["delivery"],
                    "transition": {"from": "doing", "to": "dropped"}}
        corrupt_history_record(self.project, self.item_id, 256, record=terminal)
        self.assertEqual(self.store.get(self.item_id)["status"], "dropped")
        with self.assertRaises(Denied):
            self.change()
        self.assertIsNone(self.retirement())

    def test_unsafe_retirement_messages_fail_closed(self):
        self.exhaust()
        with patch("mizu.kernel.QueueStore._publish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.change()
        intent = self.project.root / "queues/intent.json"
        pending = intent.read_bytes()
        with self.assertRaises(Denied):
            closed_pages.page_readonly(self.store, limit=10)
        self.assertEqual(intent.read_bytes(), pending)
        self.assertEqual(self.store.get(self.item_id)["status"], "dropped")
        self.assertFalse(intent.exists())
        path = history_message_path(self.project, self.item_id, 257)
        outside = self.project.root / "retirement-copy.json"
        try:
            os.link(path, outside)
        except (OSError, NotImplementedError):
            self.skipTest("Hard links unavailable")
        forget_work_view(self.project.root)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        outside.unlink()
        path.unlink()
        try:
            os.symlink(outside, path)
        except (OSError, NotImplementedError):
            self.skipTest("Symlinks unavailable")
        forget_work_view(self.project.root)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        path.unlink()
        path.mkdir()
        forget_work_view(self.project.root)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)

    def test_retired_exhausted_item_releases_smoke_pins_like_dropped(self):
        from mizu import smoke_retention, storage_runs
        from mizu.fs import now
        smoke_id = "a" * 32
        address = f"{'a' * 32}:{'b' * 64}"
        data = self.project.config.data
        seed_pair(data, smoke_id, {"status": "pass", "time": now(),
                                                 "result": {"synthetic": True}}, None)
        self.exhaust(smoke_refs=[smoke_id], source_refs=[address])
        self.assertEqual(self.last["smoke_refs"], [smoke_id])
        self.assertEqual(self.last["source_refs"], [address])
        # A small owner cap must not count the item's retained revision rows.
        with patch.object(storage_runs, "MAX_ENTRIES", 8):
            self.assertIn(address, storage_runs._live_source_refs(self.project))
        # The live exhausted item pins its refs through the read-only inventory.
        self.assertIn(smoke_id, smoke_retention.run(data)["pinned"])
        # The read-only inventory performs no recovery or writes.
        with patch("os.unlink", side_effect=AssertionError("read-only recovery")), \
                patch("mizu.kernel.queues.atomic_write", side_effect=AssertionError("read-only write")):
            self.assertIn(smoke_id, smoke_retention.run(data)["pinned"])
        retired = self.change()
        self.assertEqual(retired["status"], "dropped")
        self.assertIsNone(retired["holder"])
        self.assertIsNone(retired["wait"])
        self.assertEqual(self.store.get(self.item_id)["status"], "dropped")
        # The committed retirement itself stays within the shared safe-read bound,
        # so what the write committed remains readable; the projection does too.
        from mizu.fs import PREVIEW_BYTES
        retirement = self.retirement()
        self.assertLessEqual(len(canonical(retirement)), PREVIEW_BYTES)
        self.assertLessEqual(len(canonical(retired)), PREVIEW_BYTES)
        # Historical delivery stays replayable via the storage audit.
        self.assertEqual(audit(self.project)["work_item_events_skipped"], 0)
        # After retirement the effective dropped state pins nothing, read-only.
        with patch("os.unlink", side_effect=AssertionError("read-only recovery")), \
                patch("mizu.kernel.queues.atomic_write", side_effect=AssertionError("read-only write")):
            self.assertNotIn(smoke_id, smoke_retention.run(data)["pinned"])
        self.assertNotIn(smoke_id, smoke_retention.run(data)["pinned"])
        self.assertNotIn(address, storage_runs._live_source_refs(self.project))
        # An ordinary dropped item carrying the same refs releases identically.
        other = self.store.create(idempotency_key="ordinary-pin", title="Ordinary",
                                  actor="worker", smoke_refs=[smoke_id],
                                  source_refs=[address])["record"]["work_item"]
        self.assertIn(smoke_id, smoke_retention.run(data)["pinned"])
        self.assertIn(address, storage_runs._live_source_refs(self.project))
        self.store.transition(other["id"], expected_rev=1, status="dropped",
                              actor="worker", reason="Not needed")
        self.assertNotIn(smoke_id, smoke_retention.run(data)["pinned"])
        self.assertNotIn(address, storage_runs._live_source_refs(self.project))
