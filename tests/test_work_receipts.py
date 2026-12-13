"""Stopped receipt upgrade and non-consuming terminal queue diagnostics."""
import contextlib
import io
import json
import sys
from pathlib import Path
from unittest.mock import patch

from support import Fixture, bind_delivery
from mizu.config import load
from mizu.fs import lock, write_json
from mizu.kernel.queues import QueueStore
from mizu.message_acks import Source
from mizu.project import Project
from mizu.work_notices import message_for

DEV = Path(__file__).resolve().parents[1] / "examples/development"
sys.path.insert(0, str(DEV))
import work_receipts

QUEUE = "worker_terminals"


class ReceiptTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.base = self.project.root
        self.legacy = self.base / "work-item-receipts"
        self.project.set_control(paused=True)
        self.fragment = (DEV / "work_notices.toml").read_text()
        self.file.write_text(self.file.read_text() + "\n" + self.fragment)
        self.native = Project(load(self.file), self.project.name, read_only=True).work_items
        self.queues = QueueStore(self.base, self.native.queues)

    def drop(self, key="a", actor="worker"):
        seed = self.store.create(actor=actor, idempotency_key=key, title=key)["record"]["work_item"]
        return self.store.transition(seed["id"], expected_rev=1, status="dropped", actor=actor, reason="bye")

    def receipt(self, head, role="worker"):
        path = self.legacy / role / f"{head['id']}.{head['rev']}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        write_json(path, dict(role=role, source="work_item", event=f"work_item:{head['id']}:{head['rev']}",
                              acknowledged_at=head["updated_at"]))
        return path

    def cli(self, *args, error=None):
        with contextlib.redirect_stdout(io.StringIO()) as output, contextlib.redirect_stderr(io.StringIO()) as err:
            code = work_receipts.main(["--config", str(self.file), "--project-root", str(self.base), *args])
        if error is not None:
            self.assertEqual(code, 1, output.getvalue())
            self.assertIn(error, err.getvalue())
        else:
            self.assertEqual(code, 0, err.getvalue())
            return json.loads(output.getvalue())

    def tree(self):
        return {p: p.read_bytes() if p.is_file() else None for p in self.base.rglob("*")}

    def test_stopped_upgrade_and_live_exact_lookup(self):
        acknowledged, pending = self.drop(), self.drop("b")
        self.drop("c", "reviewer")
        self.receipt(acknowledged)
        self.receipt(pending, "reviewer")
        before = self.tree()
        plan = self.cli()["planned"]
        self.assertEqual(plan, dict(messages=2, acknowledgements=1, legacy_receipts=2))
        self.assertEqual(self.tree(), before)
        self.assertEqual(self.cli("--apply")["migrated"], plan)
        self.assertFalse(self.legacy.exists())
        self.assertEqual(self.cli("--apply")["migrated"]["messages"], 0)
        self.project.set_control(paused=False)
        before = self.tree()
        role = self.cli("--report")["roles"]["worker"]
        self.assertEqual((role["pending"], role["acknowledged"]), (1, 1))
        for head, ack in ((acknowledged, True), (pending, False)):
            report = self.cli("--report", "--item", head["id"])
            self.assertEqual(report["acknowledgements"], {"worker": {QUEUE: ack}})
        self.assertEqual(self.tree(), before)
        self.assertEqual([m["body"]["item"] for m in self.queues.pending(QUEUE, "role:worker")["messages"]],
                         [pending["id"]])
        self.cli("--apply", error="Pause")

    def test_interruption_and_backfill(self):
        head = self.drop()
        self.receipt(head)
        with patch.object(QueueStore, "_publish", side_effect=OSError("interrupted")):
            self.cli("--apply", error="interrupted")
        before = self.tree()
        self.cli("--report", error="awaits recovery")
        self.assertEqual(self.tree(), before)
        with patch.object(Source, "append", side_effect=OSError("interrupted")):
            self.cli("--apply", error="interrupted")
        self.assertTrue(self.legacy.exists())
        self.assertEqual(self.cli("--apply")["migrated"], dict(messages=0, acknowledgements=1, legacy_receipts=1))
        new = self.fragment.split("[queues.terminal_acks]")[0].replace(QUEUE, "another")
        self.file.write_text(self.file.read_text() + new)
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual(self.cli("--report", "--item", head["id"])["acknowledgements"],
                         {"worker": {QUEUE: True, "another": False}})

    def test_preflight_refuses_invalid_receipts_and_conflicts(self):
        head = self.drop()
        self.drop("b")
        mid, body = message_for(self.native, QUEUE, head)
        path = self.receipt({**head, "rev": 1})
        self.cli("--apply", error="terminal revision")
        path.unlink()
        path = self.receipt(head)
        path.write_text(path.read_text().replace("worker", "reviewer"))
        self.cli("--apply", error="Invalid work-item event receipt")
        path.unlink()
        self.assertIsNone(self.queues._message_by_id(mid))
        self.queues.append(QUEUE, {**body, "detail": "wrong"}, "host", id=mid)
        before = self.tree()
        self.cli("--apply", error="different content")
        self.assertEqual(self.tree(), before)
        with lock(self.base / "locks/queues.lock"):
            self.cli("--report", error="Already running")

    def test_wrong_ack_binding_is_not_pending_or_repaired(self):
        head = self.drop()
        self.receipt(head)
        mid, body = message_for(self.native, QUEUE, head)
        message = self.queues.append(QUEUE, body, "host", id=mid)
        source = Source.bind(message, "terminal_acks")
        token = source.token("worker")
        wrong = source.body("role:reviewer", token)
        self.queues.append(source.ack_queue, wrong, "host", refs=[mid], id=token[:32])
        before = self.tree()
        self.cli("--report", error="different content")
        self.cli("--apply", error="different content")
        self.assertEqual(self.tree(), before)

    def test_unknown_creator_and_sample_bound(self):
        head = self.drop()
        seed = self.base / "work-items" / head["id"] / "create.json"
        write_json(seed, dict(kind="imported", work_item=json.loads(seed.read_bytes())["work_item"]))
        for i in range(11):
            self.drop(str(i))
        role = self.cli("--report")["roles"]["worker"]
        self.assertEqual((role["unknown_routing"], role["missing"], len(role["missing_ids"])), (1, 11, 10))

    def test_retirement_requires_valid_sidecar(self):
        seed = self.store.create(actor="worker", idempotency_key="a", title="a")["record"]["work_item"]
        with patch("mizu.work_items.MAX_REVISIONS", 2):
            self.store.transition(seed["id"], expected_rev=1, status="doing", actor="worker")
            head = self.store.transition(seed["id"], expected_rev=2, status="dropped", actor="worker", reason="bye")
            self.receipt(head)
            path = self.base / "work-items" / head["id"] / "retirement.json"
            original = path.read_bytes()
            write_json(path, {**json.loads(original), "chain_sha256": "f" * 64})
            before = self.tree()
            self.cli("--apply", error="retirement binding")
            self.assertEqual(self.tree(), before)
            path.write_bytes(original)
            self.assertEqual(self.cli("--apply")["migrated"]["acknowledgements"], 1)

    def test_reopened_completion_receipt_only_archived(self):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run="run-1", outcome="done", summary="Snapshot",
            verification={"passed": True, "code_digest": captured["code_digest"], "run": "run-1"})
        self.project.snapshots.publish(snapshot)
        seed = self.store.create(actor="worker", idempotency_key="a", title="a")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        head = self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                                     reason="Done", snapshot_id=snapshot["id"])
        path = self.receipt(head)
        raw = path.read_bytes()
        self.assertEqual(self.cli()["planned"]["acknowledgements"], 1)
        self.store.reopen(seed["id"], expected_rev=4, reason="Reassess", actor="operator")
        self.assertEqual(self.cli("--apply")["migrated"], dict(messages=0, acknowledgements=0, legacy_receipts=1))
        self.assertEqual((self.base / "work-item-receipts.backup" / "worker" / path.name).read_bytes(), raw)
