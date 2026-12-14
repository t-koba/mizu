"""Admission and display must observe the same set without the same scan."""
import contextlib
import sqlite3
from unittest.mock import patch

from mizu_development import open_pages
from support import DevelopmentWorkFixture, index_items
from mizu.ledger import NAME


class ReadyAdmissionTests(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def create(self, key):
        return self.store.create(actor="worker", idempotency_key=key, title=key)["record"]["work_item"]

    def parity(self, role="worker", **kwargs):
        page = open_pages.page_ready(self.store, limit=1, role_name=role, **kwargs)
        facts = open_pages.ready_admission(self.store, role_name=role, **kwargs)
        self.assertEqual(facts, {key: page[key] for key in (
            "total", "signature", "unknown_blocked", "held_pending_waits", "coverage_complete")})
        return facts

    def test_reopen_binds_proof_and_audit_repairs_buckets(self):
        target, waiter = self.create("target"), self.create("waiter")
        self.store.transition(waiter["id"], expected_rev=1, actor="worker", status="blocked",
                              wait={"kind": "object_resolved", "subject": {"type": "work_item", "id": target["id"]}})
        self.store.transition(target["id"], expected_rev=1, actor="worker", status="dropped", reason="obsolete")
        before = self.parity()
        self.project.prepare_queues("worker")
        self.assertIn("wait_resolution", self.store.get(waiter["id"]))
        after = self.parity()
        self.assertEqual((before["total"], after["total"]), (1, 1))
        self.assertNotEqual(before["signature"], after["signature"])
        self.assertEqual(self.parity("reviewer")["total"], 0)
        self.assertEqual(self.parity(None), after)
        with contextlib.closing(sqlite3.connect(self.project.root / NAME)) as db, db:
            db.execute("UPDATE ready_static SET sum=?", ("0" * 64,))
        report = self.store.audit(repair=True)
        self.assertEqual(report["divergent"], ["ready-static:held:worker"])
        self.assertTrue(report["repaired"])
        self.assertTrue(self.store.audit()["consistent"])
        self.assertEqual(self.parity(), after)

    def test_named_probe_seeks_only_visible_buckets_and_waits(self):
        seed = self.create("seed")
        held = dict(seed, status="doing", holder="worker")
        legacy = dict(held, wait={"kind": "inert"})
        visible = [seed, dict(held, wait=None), legacy, dict(legacy, status="blocked", holder=None)]
        with (patch.object(self.store.snapshots, "get", side_effect=AssertionError),
              patch.object(self.store, "wait_settings", side_effect=AssertionError)):
            self.parity()
        head = {"id": "a" * 64, "code_digest": "b" * 64}
        read = self.store._ledger.read
        plans = []

        @contextlib.contextmanager
        def measured(*args, **kwargs):
            with read(*args, **kwargs) as db:
                sql = []
                db.set_trace_callback(sql.append)
                db.set_progress_handler(lambda: steps.append(1) or 0, 1)
                yield db
                db.set_progress_handler(None, 1)
                db.set_trace_callback(None)
                for query in sql:
                    plans.extend(row[3] for row in db.execute("EXPLAIN QUERY PLAN " + query))

        costs = []
        for count in (4, 512):
            foreign = [dict(item, holder=f"other{i}") for i in range(count)
                       for item in (held, legacy, dict(legacy, wait={"kind": "ci"}), visible[-1])]
            published = [dict(held, status=status, wait={"kind": "code_change", "digest": f"{i:064x}"})
                         for i in range(count) for status in ("blocked", "doing")]
            index_items(self.project.root, (dict(item, id=f"wi_{i:032x}")
                        for i, item in enumerate(visible + foreign + published)), replace=True)
            steps = []
            with (patch.object(self.store.snapshots, "get", return_value=head) as snapshot,
                  patch.object(self.store._ledger, "read", measured),
                  patch.object(self.store, "_decode", wraps=self.store._decode) as decode,
                  patch("mizu_development.work_rows.open_row", side_effect=AssertionError)):
                facts = open_pages.ready_admission(self.store, role_name="worker")
            self.assertEqual(decode.call_count, 2)
            snapshot.assert_called_once_with()
            with patch.object(self.store.snapshots, "get", return_value=head):
                self.assertEqual(facts, self.parity())
            self.assertEqual((facts["total"], facts["unknown_blocked"], facts["held_pending_waits"]), (2 + 2 * count, 1, 1))
            costs.append(len(steps))
        self.assertLessEqual(costs[1], costs[0] * 2, costs)
        for index in ("items_doing_remaining", "items_blocked_remaining", "items_ci_wait"):
            self.assertTrue(any(index in plan and "holder=?" in plan for plan in plans), plans)
        self.assertTrue(any("SEARCH ready_static" in plan for plan in plans), plans)
        self.assertFalse(any("SCAN " in plan or "TEMP B-TREE" in plan for plan in plans), plans)

    def test_published_groups_share_page_witness_and_visibility(self):
        seed = self.create("seed")
        head = {"id": "a" * 64, "code_digest": "b" * 64}
        pending = {"kind": "code_change", "digest": head["code_digest"]}
        changed = dict(pending, digest="c" * 64, smoke_refs=["d" * 32])
        blocked = dict(seed, status="blocked", holder="worker")
        rows = [dict(blocked, wait=wait) for wait in (
            pending, changed, dict(pending, digest="bad"), dict(changed, extra=True),
            dict(pending, smoke_refs=["bad"]))]
        rows += [dict(blocked, status="doing", wait=wait) for wait in (pending, changed)]
        rows += [dict(blocked, holder=None, wait=changed),
                 dict(blocked, holder=None, wait={"kind": "snapshot_identity", "snapshot_id": head["id"]})]
        index_items(self.project.root, (dict(row, id=f"wi_{i:032x}") for i, row in enumerate(rows)),
                    replace=True)

        def check(total, unknown, held, role="worker", writers=("worker",)):
            facts = self.parity(role, writer_roles=set(writers))
            self.assertEqual((facts["total"], facts["unknown_blocked"], facts["held_pending_waits"]),
                             (total, unknown, held))

        with patch.object(self.store.snapshots, "get", return_value=head):
            check(4, 3, 1)
            check(3, 3, 1, writers=("worker", "other"))
            check(3, 3, 0, role=None)
            check(1, 0, 0, role="other")
            with patch.object(self.store, "wait_settings", side_effect=OSError):
                check(0, 7, 2)
        with patch.object(self.store.snapshots, "get", return_value={"code_digest": head["code_digest"]}):
            check(1, 6, 2)
        with patch.object(self.store.snapshots, "get", side_effect=OSError):
            check(0, 7, 2)
