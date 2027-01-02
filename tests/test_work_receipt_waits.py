"""Bounded receipt-wait discovery derived only from work_history."""
import sqlite3
from contextlib import closing
from unittest.mock import Mock, patch

import support  # noqa: F401  (puts src on the path)
from support import (Fixture, history_message, history_message_path,
                     remove_history_message, with_vcs_wait_driver)
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.project import Project
from mizu_development.publication import Publication
from mizu_development import ci_waits, work_wait_results
from mizu_development.vcs_proposal_poll import poll_proposals
from mizu_development.work_current_view import (RECEIPT_WAIT_NAME,
                                                 advance_receipt_waits,
                                                 receipt_wait_page)
from mizu_development.work_queue_store import QueueWorkStore

SHA = "b" * 40


class ReceiptWaitIndexTests(Fixture):
    def setUp(self):
        super().setUp()
        self.config = with_vcs_wait_driver(self.config, updates={
            "poll_enabled": True, "poll_proposals_enabled": True,
            "command": ["configured-adapter"], "observation_queue": "proposals",
            "ci_branch": "published"})
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.snapshot = self.project.snapshots.get()
        publication = Publication(
            self.project.root, "d" * 40, self.snapshot["code_digest"],
            "published", "push",
            projection=public_source_identity(self.snapshot["files"]))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        self.receipt = publication.complete(intent, SHA)
        self.ci = {"kind": "ci", "publication_id": self.receipt["publication_id"],
                   "checks": ["unit"]}
        self.publication_ci = {"kind": "publication_ci",
                               "snapshot_id": self.snapshot["id"], "checks": ["unit"]}
        self.proposal_row = {
            "id": "forge:owner/repo#1", "state": "open", "draft": False,
            "head": {"repo": "owner/repo", "ref": "refs/heads/published", "sha": SHA},
            "base": {"repo": "owner/repo", "ref": "main", "sha": "e" * 40}}
        self.proposal_state = {}
        self.clock = 1000
        self.proposal = {"kind": "proposal_merged",
                         "proposal_id": self.proposal_row["id"],
                         "publication_id": self.receipt["publication_id"]}

    def poll_proposal(self):
        self.clock += 30
        result = poll_proposals(
            self.config, self.project, self.proposal_state, now=self.clock,
            interval=15, reader=Mock(return_value={
                "proposals": [self.proposal_row], "complete": True}))
        self.assertTrue(result["ok"], result)

    def seed(self, key):
        return self.store.create(actor="worker", idempotency_key=key,
                                 title=f"Item {key}")["record"]["work_item"]

    def index_path(self):
        return self.project.root / RECEIPT_WAIT_NAME

    def assert_binding(self, row, item, rev):
        message = history_message(self.project, item, rev)
        record = self.store._history_record(item, rev)
        self.assertEqual(row["item"], item)
        self.assertEqual(row["event"], message["id"])
        self.assertEqual(row["seq"], message["seq"])
        self.assertEqual(row["rev"], rev)
        self.assertEqual(row["holder"], record["holder"])
        self.assertEqual(row["wait_digest"], digest(canonical(record["wait"])))

    def test_interleaved_history_enumerates_only_current_active_receipt_waits(self):
        self.poll_proposal()
        first = self.seed("first")
        second = self.seed("second")
        third = self.seed("third")
        # Interleave revisions across items; older and non-receipt waits vanish.
        first_blocked = self.store.transition(
            first["id"], expected_rev=1, status="blocked", actor="worker", wait=self.ci)
        self.store.transition(second["id"], expected_rev=1, status="blocked", actor="worker",
                              wait={"kind": "code_change"})
        third_blocked = self.store.transition(
            third["id"], expected_rev=1, status="blocked", actor="worker",
            wait=self.proposal)
        doing = self.store.transition(
            self.seed("doing")["id"], expected_rev=1, status="doing", actor="worker",
            wait=self.ci)
        published = self.store.transition(
            self.seed("published")["id"], expected_rev=1, status="blocked", actor="worker",
            wait=self.publication_ci)
        later = self.store.transition(
            self.seed("later")["id"], expected_rev=1, status="blocked", actor="worker",
            wait=self.ci)
        self.store.transition(first["id"], expected_rev=2, status="open", actor="worker")

        page = receipt_wait_page(self.store, limit=100)
        self.assertTrue(page["ready"])
        rows = {row["item"]: row for row in page["items"]}
        self.assertEqual(set(rows), {third["id"], doing["id"], later["id"], published["id"]})
        self.assert_binding(rows[third["id"]], third["id"], third_blocked["rev"])
        self.assertEqual(rows[third["id"]]["kind"], "proposal_merged")
        self.assert_binding(rows[doing["id"]], doing["id"], doing["rev"])
        self.assertEqual(rows[doing["id"]]["kind"], "ci")
        self.assert_binding(rows[later["id"]], later["id"], later["rev"])
        self.assert_binding(rows[published["id"]], published["id"], published["rev"])
        self.assertEqual(rows[published["id"]]["kind"], "publication_ci")
        # A non-target wait and a superseded wait are absent.
        self.assertNotIn(first_blocked["id"], rows)
        self.assertNotIn(second["id"], rows)
        self.assertEqual(list(rows), sorted(rows))

    def test_ci_poll_discovers_complete_waiters_through_the_index(self):
        seed = self.seed("indexed-ci-poll")
        item = self.store.transition(seed["id"], expected_rev=1, status="blocked",
                                     actor="worker", wait=self.ci)
        self.assertTrue(receipt_wait_page(self.store, limit=100)["ready"])
        status = {"branch": "published", "sha": SHA, "complete": True,
                  "checks": [{"check": "unit", "sha": SHA, "state": "success"}]}
        with patch.object(self.store, "current_items", side_effect=AssertionError("full item scan")):
            result = ci_waits.poll(self.config, self.project, {}, now=self.clock + 30,
                                   interval=15, reader=Mock(return_value=status))
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["observed"], 1)
        self.assertIsNotNone(ci_waits.terminal_evidence(self.store, item))

    def test_proposal_observation_discovers_waiters_through_the_index(self):
        self.poll_proposal()  # establish the complete proposal endpoint facts
        seed = self.seed("indexed-proposal-poll")
        self.store.transition(seed["id"], expected_rev=1, status="blocked",
                              actor="worker", wait=self.proposal)
        self.assertTrue(receipt_wait_page(self.store, limit=100)["ready"])
        with patch.object(self.store, "current_items", side_effect=AssertionError("full item scan")):
            self.poll_proposal()
        self.assertTrue(self.index_path().exists())

    def test_bounded_catch_up_page_continuation_and_reopen(self):
        # Seed first so the interleaved append sequence contains several items.
        items = [self.seed(f"item-{index}")["id"] for index in range(5)]
        for index, item_id in enumerate(items):
            self.store.transition(item_id, expected_rev=1, status="blocked",
                                  actor="worker", wait=self.ci)
        head = self.store.change_head()

        first = receipt_wait_page(self.store, limit=2, advance_limit=3)
        self.assertFalse(first["ready"])
        self.assertEqual(first["items"], [])
        self.assertLess(first["indexed_seq"], head)
        self.assertIsNotNone(first["next_cursor"])
        advanced = advance_receipt_waits(self.store, limit=3)
        self.assertFalse(advanced["caught_up"])

        # Bounded retries continue against the original exact head, without a
        # partial page or a moving target.
        page = first
        resume = first["next_cursor"]
        for _ in range(20):
            if page["ready"]:
                break
            page = receipt_wait_page(self.store, cursor=resume, limit=2, advance_limit=3)
            resume = page["next_cursor"]
        self.assertTrue(page["ready"])
        self.assertEqual(page["head_seq"], head)
        self.assertEqual(page["head_id"],
                         history_message(self.project, items[-1], 2)["id"])
        seen = [row["item"] for row in page["items"]]
        cursor = page["next_cursor"]
        self.assertIsNotNone(cursor)
        pinned = (page["head_seq"], page["head_id"])
        while cursor is not None:
            page = receipt_wait_page(self.store, cursor=cursor, limit=2, advance_limit=3)
            self.assertTrue(page["ready"])
            self.assertEqual((page["head_seq"], page["head_id"]), pinned)
            seen.extend(row["item"] for row in page["items"])
            cursor = page["next_cursor"]
        self.assertEqual(seen, sorted(items))

        # Reopen the store and continue an old cursor from the persisted index.
        reopened = QueueWorkStore(self.project)
        first_page = receipt_wait_page(reopened, limit=2)
        second = receipt_wait_page(reopened, cursor=first_page["next_cursor"], limit=2)
        self.assertEqual([row["item"] for row in first_page["items"]],
                         sorted(items)[:2])
        self.assertEqual([row["item"] for row in second["items"]],
                         sorted(items)[2:4])

    def test_changes_after_a_pinned_head_fail_closed_until_reopen(self):
        for key in ("one", "two"):
            self.store.transition(self.seed(key)["id"], expected_rev=1, status="blocked",
                                  actor="worker", wait=self.ci)
        page = receipt_wait_page(self.store, limit=1)
        self.assertTrue(page["ready"])
        cursor = page["next_cursor"]
        old_head = page["head_seq"]
        self.assertIsNotNone(cursor)

        self.store.transition(self.seed("after")["id"], expected_rev=1, status="blocked",
                              actor="worker", wait=self.ci)
        with self.assertRaisesRegex(Denied, "head mismatch"):
            receipt_wait_page(self.store, cursor=cursor, limit=1)
        reopened = receipt_wait_page(self.store, limit=100)
        self.assertTrue(reopened["ready"])
        self.assertGreater(reopened["head_seq"], old_head)
        self.assertEqual(len(reopened["items"]), 3)
        with self.assertRaisesRegex(Denied, "head mismatch"):
            receipt_wait_page(self.store, cursor=cursor, limit=1)

    def test_receipt_mirror_resumes_across_unrelated_history(self):
        items = [self.seed(key)["id"] for key in ("one", "two")]
        for item_id in items:
            self.store.transition(item_id, expected_rev=1, status="blocked",
                                  actor="worker", wait=self.ci)
        first = work_wait_results.mirror_page(self.project, limit=1)
        self.assertTrue(first["ready"])
        cursor = first["next_cursor"]
        self.assertIsNotNone(cursor)
        self.seed("unrelated")
        resumed = work_wait_results.mirror_page(self.project, cursor=cursor, limit=1)
        self.assertTrue(resumed["ready"])
        self.assertTrue(resumed["done"])
        self.assertIsNone(resumed["next_cursor"])
        self.assertEqual(resumed["rows"], [])

    def test_append_during_catch_up_invalidates_the_pinned_resume_cursor(self):
        for key in ("one", "two", "three"):
            self.store.transition(self.seed(key)["id"], expected_rev=1, status="blocked",
                                  actor="worker", wait=self.ci)
        page = receipt_wait_page(self.store, limit=1, advance_limit=1)
        self.assertFalse(page["ready"])
        cursor = page["next_cursor"]
        self.assertIsNotNone(cursor)
        pinned_head = page["head_seq"]

        self.store.transition(self.seed("later")["id"], expected_rev=1, status="blocked",
                              actor="worker", wait=self.ci)
        with self.assertRaisesRegex(Denied, "head mismatch"):
            receipt_wait_page(self.store, cursor=cursor, limit=1, advance_limit=1)

        reopened = receipt_wait_page(self.store, limit=100, advance_limit=100)
        self.assertTrue(reopened["ready"])
        self.assertGreater(reopened["head_seq"], pinned_head)
        self.assertEqual(len(reopened["items"]), 4)

    def test_source_gap_fails_closed(self):
        first = self.seed("first")
        second = self.seed("second")
        self.store.transition(first["id"], expected_rev=1, status="blocked",
                              actor="worker", wait=self.ci)
        remove_history_message(self.project, second["id"], 1)
        with self.assertRaises(Denied):
            receipt_wait_page(self.store)

    def test_pruned_history_fails_closed(self):
        item = self.seed("item")
        self.store.transition(item["id"], expected_rev=1, status="blocked",
                              actor="worker", wait=self.ci)
        retain = self.project.root / "queues" / "work_history" / "retain.json"
        retain.write_bytes(canonical({"seq": 1, "scanned": 1, "sweep": 2, "revision": 1}))
        with self.assertRaisesRegex(Denied, "pruned"):
            receipt_wait_page(self.store)

    def test_altered_row_is_rejected_until_audit_repair(self):
        item = self.seed("item")
        self.store.transition(item["id"], expected_rev=1, status="blocked",
                              actor="worker", wait=self.ci)
        page = receipt_wait_page(self.store)
        self.assertTrue(page["ready"])
        self.assertEqual(len(page["items"]), 1)
        with closing(sqlite3.connect(self.index_path())) as db, db:
            db.execute("UPDATE waits SET holder = 'someone-else'")
        with self.assertRaisesRegex(Denied, "Malformed work receipt-wait index"):
            ci_waits.delivery(self.store, "worker")  # A forged holder cannot hide this wait.
        self.assertTrue(self.store.audit(repair=True)["repaired"])
        self.assertFalse(self.index_path().exists())
        self.assertEqual(receipt_wait_page(self.store), page)

    def test_cached_candidate_requires_its_non_head_source(self):
        item = self.seed("item")
        self.store.transition(item["id"], expected_rev=1, status="blocked",
                              actor="worker", wait=self.ci)
        self.seed("later")
        self.assertTrue(receipt_wait_page(self.store)["ready"])
        # Bypass fixture invalidation: the checkpoint and candidate still match.
        history_message_path(self.project, item["id"], 2).unlink()
        with self.assertRaises(Denied):
            receipt_wait_page(self.store)
