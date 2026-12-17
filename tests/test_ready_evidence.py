"""Ready-page evidence and derived index audit."""
import contextlib
import sqlite3
from unittest.mock import patch

from mizu_development import open_pages
from support import DevelopmentWorkFixture, index_items
from mizu.ledger import NAME


class ReadyEvidenceTests(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items

    def create(self, key):
        return self.store.create(actor="worker", idempotency_key=key, title=key)["record"]["work_item"]

    def page(self, role="worker", **kwargs):
        return open_pages.page_ready(self.store, limit=1, role_name=role, **kwargs)

    def test_reopen_binds_proof_and_audit_repairs_buckets(self):
        target, waiter = self.create("target"), self.create("waiter")
        self.store.transition(waiter["id"], expected_rev=1, actor="worker", status="blocked",
                              wait={"kind": "object_resolved", "subject": {"type": "work_item", "id": target["id"]}})
        self.store.transition(target["id"], expected_rev=1, actor="worker", status="dropped", reason="obsolete")
        before = self.page()
        self.project.prepare_queues("worker")
        self.assertIn("wait_resolution", self.store.get(waiter["id"]))
        after = self.page()
        self.assertEqual((before["total"], after["total"]), (1, 1))
        self.assertNotEqual(before["signature"], after["signature"])
        self.assertEqual(self.page("reviewer")["total"], 0)
        self.assertEqual(self.page(None)["signature"], after["signature"])
        with contextlib.closing(sqlite3.connect(self.project.root / NAME)) as db, db:
            db.execute("UPDATE ready_static SET sum=?", ("0" * 64,))
        report = self.store.audit(repair=True)
        self.assertEqual(report["divergent"], ["ready-static:held:worker"])
        self.assertTrue(report["repaired"])
        self.assertTrue(self.store.audit()["consistent"])
        self.assertEqual(self.page()["signature"], after["signature"])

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
            facts = self.page(role, writer_roles=set(writers))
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
