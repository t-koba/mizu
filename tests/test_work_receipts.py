"""Userland terminal receipts: exact identity and digest, fail-closed matching."""
import dataclasses
import hashlib
import json
import sys
import tomllib
import unittest
from pathlib import Path

import support  # noqa: F401  (puts src on the path)
from support import DevelopmentWorkFixture, bind_delivery
from mizu.project import Project

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
sys.path.insert(0, str(ROOT / "examples" / "development"))
import convert_work
import work_receipts

ITEM = "wi_" + "a" * 32
ACK = "2026-12-10T00:00:00+00:00"


def payload(status="done", rev=4, title="Terminal"):
    return {"kind": "transition", "item": ITEM, "rev": rev, "status": status,
            "title": title}


def terminal(body=None, creator="worker"):
    return {"payload": body or payload(), "creator": creator}


def roles():
    return {"worker": {"actions": ["done"], "sources": "own"},
            "reviewer": {"actions": ["done"], "sources": "any"},
            "reporter": {"actions": ["dropped"], "sources": "any"}}


class ReceiptSummaryTests(unittest.TestCase):
    def test_missing_receipt_is_pending_never_acknowledged(self):
        result = work_receipts.report([terminal()], [], roles())
        self.assertEqual(result["coverage"], "replayed_terminal_events_only")
        self.assertTrue(result["supported"])
        event = f"work_item:{ITEM}:4"
        self.assertEqual(result["roles"]["worker"]["pending"], [event])
        self.assertEqual(result["roles"]["worker"]["acknowledged"], [])
        self.assertEqual(result["roles"]["reviewer"]["pending"], [event])
        self.assertEqual(result["roles"]["reporter"],
                         {"pending": [], "pending_count": 0,
                          "acknowledged": [], "acknowledged_count": 0})

    def test_exact_receipt_acknowledges_only_its_role(self):
        body = payload()
        receipt = work_receipts.build_receipt("worker", body, ACK)
        self.assertEqual(receipt["source"], "work_item")
        self.assertEqual(receipt["event"], f"work_item:{ITEM}:4")
        self.assertEqual(receipt["digest"], hashlib.sha256(
            json.dumps(body, ensure_ascii=False, sort_keys=True,
                       separators=(",", ":")).encode("utf-8")).hexdigest())
        result = work_receipts.report([terminal(body)], [receipt], roles())
        self.assertTrue(result["supported"])
        event = f"work_item:{ITEM}:4"
        self.assertEqual(result["roles"]["worker"]["acknowledged"], [event])
        self.assertEqual(result["roles"]["worker"]["acknowledged_count"], 1)
        self.assertEqual(result["roles"]["reviewer"]["pending"], [event])

    def test_wrong_digest_refuses_the_report(self):
        body = payload()
        receipt = work_receipts.build_receipt("worker", body, ACK)
        changed = receipt | {"digest": "0" * 64}
        result = work_receipts.report([terminal(body)], [changed], roles())
        self.assertFalse(result["supported"])
        self.assertEqual(result["coverage"], "incomplete")
        self.assertNotIn("roles", result)

    def test_duplicate_receipts_refuse_the_report(self):
        body = payload()
        receipt = work_receipts.build_receipt("worker", body, ACK)
        result = work_receipts.report([terminal(body)], [receipt, receipt], roles())
        self.assertFalse(result["supported"])
        self.assertIn("duplicate", result["error"])

    def test_unestablished_event_refuses_the_report(self):
        receipt = work_receipts.build_receipt("worker", payload(), ACK)
        other = payload(rev=5)
        result = work_receipts.report([terminal(other)], [receipt], roles())
        self.assertFalse(result["supported"])
        self.assertIn("cannot be established", result["error"])

    def test_duplicate_terminal_event_refuses_the_report(self):
        result = work_receipts.report(
            [terminal(payload()), terminal(payload(title="Changed"))], [], roles())
        self.assertFalse(result["supported"])
        self.assertIn("duplicate terminal", result["error"])

    def test_malformed_receipts_refuse_the_report(self):
        body = payload()
        good = work_receipts.build_receipt("worker", body, ACK)
        cases = {
            "extra": good | {"extra": 1},
            "missing": {key: value for key, value in good.items() if key != "digest"},
            "source": good | {"source": "queue"},
            "role": good | {"role": "Worker"},
            "event": good | {"event": f"work_item:{ITEM}"},
            "digest": good | {"digest": "A" * 64},
            "naive": good | {"acknowledged_at": "2026-12-10T00:00:00"},
            "timestamp": good | {"acknowledged_at": "not-a-time"},
        }
        for name, receipt in cases.items():
            with self.subTest(name=name):
                result = work_receipts.report([terminal(body)], [receipt], roles())
                self.assertFalse(result["supported"])
                self.assertEqual(result["coverage"], "incomplete")
                self.assertNotIn("roles", result)

    def test_current_route_drops_stale_receipts(self):
        body = payload()
        done_receipt = work_receipts.build_receipt("reporter", body, ACK)
        result = work_receipts.report([terminal(body)], [done_receipt], roles())
        self.assertTrue(result["supported"])
        self.assertEqual(result["roles"]["reporter"],
                         {"pending": [], "pending_count": 0,
                          "acknowledged": [], "acknowledged_count": 0})

        own = {"reviewer": {"actions": ["done"], "sources": "own"}}
        reviewer_receipt = work_receipts.build_receipt("reviewer", body, ACK)
        result = work_receipts.report([terminal(body)], [reviewer_receipt], own)
        self.assertTrue(result["supported"])
        self.assertEqual(result["roles"]["reviewer"]["pending"], [])
        self.assertEqual(result["roles"]["reviewer"]["acknowledged"], [])

    def test_imported_item_without_creator_has_no_own_route(self):
        result = work_receipts.report([terminal(creator=None)], [], roles())
        self.assertTrue(result["supported"])
        self.assertEqual(result["roles"]["worker"]["pending"], [])
        self.assertEqual(result["roles"]["reviewer"]["pending"],
                         [f"work_item:{ITEM}:4"])

    def test_invalid_payload_and_subscription_refuse(self):
        with self.assertRaises(work_receipts.ReceiptError):
            work_receipts.build_receipt("worker", payload(status="doing"), ACK)
        with self.assertRaises(work_receipts.ReceiptError):
            work_receipts.build_receipt("worker", payload(), "2026-12-10T00:00:00")
        cases = (
            {"worker": {"actions": ["done"], "sources": "some"}},
            {"worker": {"actions": ["doing"], "sources": "own"}},
            {"worker": {"actions": ["done", "done"], "sources": "own"}},
            {"Worker": {"actions": ["done"], "sources": "own"}},
        )
        for subscriptions in cases:
            with self.subTest(subscriptions=subscriptions):
                result = work_receipts.report([terminal()], [], subscriptions)
                self.assertFalse(result["supported"])
        empty = work_receipts.report(
            [terminal()], [], {"worker": {"actions": [], "sources": "own"}})
        self.assertTrue(empty["supported"])
        self.assertEqual(empty["roles"]["worker"],
                         {"pending": [], "pending_count": 0,
                          "acknowledged": [], "acknowledged_count": 0})


class ConvertedChainReceiptTests(DevelopmentWorkFixture):
    def setUp(self):
        super().setUp()
        configured = dict(self.config.roles)
        configured["worker"] = dataclasses.replace(
            configured["worker"], work_item_events=("done",), work_item_sources="own")
        configured["reviewer"] = dataclasses.replace(
            configured["reviewer"], work_item_events=("done",), work_item_sources="any")
        configured["reporter"] = dataclasses.replace(
            configured["reporter"], work_item_events=("dropped",), work_item_sources="any")
        self.config = dataclasses.replace(self.config, roles=configured)
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items

    def snapshot(self):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": "run-1"}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run="run-1", outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def test_reader_matches_a_converted_done_chain(self):
        snapshot = self.snapshot()
        seed = self.store.create(actor="worker", idempotency_key="receipts-done",
                                 title="Receipt route")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                              reason="Done", snapshot_id=snapshot["id"])
        record = self.store.get(seed["id"])
        _, messages = convert_work.chain_plan(self.project.root, seed["id"], SCHEMA)
        item_event = messages[0]["body"]
        terminal_body = next(
            row["body"] for row in messages
            if row["body"]["kind"] == "transition"
            and row["body"]["status"] == "done"
            and row["body"]["rev"] == record["rev"])
        self.assertEqual(item_event["creator"], "worker")
        receipt = work_receipts.build_receipt("worker", terminal_body, ACK)
        subscriptions = {
            "worker": {"actions": ["done"], "sources": "own"},
            "reviewer": {"actions": ["done"], "sources": "any"},
            "reporter": {"actions": ["dropped"], "sources": "any"},
        }
        result = work_receipts.report(
            [{"payload": terminal_body, "creator": item_event["creator"]}],
            [receipt], subscriptions)
        self.assertTrue(result["supported"])
        event = f"work_item:{seed['id']}:{record['rev']}"
        self.assertEqual(result["roles"]["worker"]["acknowledged"], [event])
        self.assertEqual(result["roles"]["reviewer"]["pending"], [event])
        self.assertEqual(result["roles"]["reporter"]["pending"], [])
