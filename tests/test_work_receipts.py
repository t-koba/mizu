"""Stopped receipt upgrade and non-consuming terminal queue diagnostics."""
import contextlib
from dataclasses import replace
import io
import json
import sys
from pathlib import Path
from unittest.mock import patch

from support import Fixture, bind_delivery, corrupt_history_record, history_record
from mizu.config import load
from mizu.errors import Denied
from mizu.fs import canonical, digest, lock, write_json
from mizu.kernel.queues import QueueStore
from mizu.message_acks import Source
from mizu.project import Project
from mizu_development.progress import PROGRESS_SIGNALS
from mizu_development.finish import progress_record as _progress_record
from mizu.work_items import HISTORY_RETIREMENT_ORDINAL
from test_work_notices import message_for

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

    def test_apply_refuses_unrelated_interrupted_append(self):
        mid, body = message_for(self.native, QUEUE, self.drop())
        with patch.object(QueueStore, "_publish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.queues.append(QUEUE, {**body, "detail": "other"}, "host", id=mid)
        before = self.tree()
        self.cli("--apply", error="awaits recovery")
        self.assertEqual(self.tree(), before)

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
        creation = history_record(self.project, head["id"], 1)
        corrupt_history_record(self.project, head["id"], 1, record={
            "kind": "imported", "work_item": creation["work_item"]})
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
            original = history_record(self.project, head["id"], HISTORY_RETIREMENT_ORDINAL)
            corrupt_history_record(self.project, head["id"], HISTORY_RETIREMENT_ORDINAL,
                                   lambda value: {**value, "chain_sha256": "f" * 64})
            before = self.tree()
            self.cli("--apply", error="retirement binding")
            self.assertEqual(self.tree(), before)
            corrupt_history_record(self.project, head["id"], HISTORY_RETIREMENT_ORDINAL,
                                   record=original)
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
    def publish(self, progress=None):
        snapshots = self.project.snapshots
        snapshots.publish(snapshots.create(snapshots.capture_files(self.project.workspace),
            goal="Goal", state="State", run=None, outcome="wait", summary="change", progress=progress))

    def resolutions(self, count):
        ids = []
        for n in range(count):
            key = f"wait-{n}"
            item = self.store.create(actor="worker", idempotency_key=key, title=key)["record"]["work_item"]
            self.store.transition(item["id"], expected_rev=1, status="blocked", actor="worker",
                                  wait={"kind": "code_change"})
            ids.append(item["id"])
        (self.project.workspace / "change.txt").write_text("change")
        self.publish()
        # Reproduce histories written before the notice producer was installed.
        with patch("mizu.work_notices._plan", return_value=None):
            self.project.prepare_queues("worker")
        return sorted(f"{key}:{self.store.get(key)['wait_resolution']['wait_rev']}" for key in ids)

    def prior(self, exact, high=None, role="worker"):
        progress = _progress_record(self.project.snapshots.get(), role, self.config.limits.progress_signals,
            {name: False for name in PROGRESS_SIGNALS}, "wait", ready_work=True, ready_work_signature="c" * 64)
        progress.update(schema=4, wait_resolution_tokens=exact)
        if high is not None:
            progress.update(schema=5, wait_resolution_high_water=high)
        self.publish(progress)

    def test_resolution_exact_and_overflow(self):
        tokens = self.resolutions(4)
        first, boundary, pending, exact = tokens
        total = sum(int(digest(f"wait-resolution-token-v1\0{t}".encode()), 16) for t in tokens)
        signature = digest(canonical(["wait-resolution-set-v1", "worker", 4, f"{total % (1 << 256):064x}"]))
        high = dict(signature=signature, token=boundary)
        self.prior([exact], role="reviewer")
        self.assertEqual(self.cli("--resolutions")["planned"]["acknowledgements"], 0)
        self.prior([exact])
        self.assertEqual(self.cli("--resolutions")["planned"]["acknowledgements"], 1)
        for stale in (dict(high, signature="0" * 64), dict(high, token=boundary[:-1] + "1")):
            self.prior([exact], stale)
            self.assertEqual(self.cli("--resolutions")["planned"]["acknowledgements"], 1)
        self.prior([exact], high)
        legacy = self.receipt(self.drop())
        before = self.tree()
        plan = self.cli("--resolutions")["planned"]
        self.assertEqual(plan, dict(messages=4, acknowledgements=3))
        self.assertEqual(before, self.tree())
        with patch.object(QueueStore, "_publish", side_effect=OSError("interrupted")):
            self.cli("--resolutions", "--apply", error="interrupted")
        self.cli("--resolutions", "--report", error="awaits recovery")
        self.assertEqual(self.cli("--resolutions", "--apply")["migrated"], plan)
        self.assertEqual(legacy.read_bytes(), before[legacy])
        self.assertEqual(self.cli("--resolutions", "--apply")["migrated"], dict(messages=0, acknowledgements=0))
        self.project.set_control(paused=False)
        for token in (first, boundary, pending, exact):
            detail = self.cli("--resolutions", "--report", "--item", token.split(":")[0])
            self.assertEqual(detail["acknowledgements"], {"worker": {"worker_resolutions": token != pending}})

    def add_builder(self, route):
        config = self.file.read_text()
        writer = config[config.index("[roles.worker]"):config.index("[roles.searcher]")]
        self.file.write_text(config + "\n" + route.replace("worker", "builder")
                             + writer.replace("[roles.worker]", "[roles.builder]"))

    def test_terminal_routes_are_project_specific(self):
        self.add_builder(self.fragment.split("[queues.terminal_acks]")[0])
        self.receipt(self.drop())
        shared = self.file.read_text()
        matching = shared.replace('values = ["builder"]', 'values = ["worker"]')
        self.file.write_text(matching.replace('"role:builder"', '"role:worker", "role:builder"'))
        before = self.tree()
        self.assertEqual(self.cli("--report")["roles"]["builder"]["missing"], 1)
        self.cli(error="Cannot wake builder")
        self.cli("--apply", error="Cannot wake builder")
        self.assertEqual(self.tree(), before)

        self.file.write_text(shared)
        plan = self.cli()["planned"]
        self.assertEqual(plan, dict(messages=1, acknowledgements=1, legacy_receipts=1))
        self.assertEqual(self.cli("--apply")["migrated"], plan)

    def test_assigned_unrelated_builder_needs_no_wake_unless_matching(self):
        self.add_builder(self.fragment.split("[queues.terminal_acks]")[0])
        settings = self.base / "project.toml"
        settings.write_text(settings.read_text().replace(
            'roles = ["worker", "searcher", "reviewer", "reporter", "consult"]',
            'roles = ["worker", "searcher", "reviewer", "reporter", "consult", "builder"]'))
        self.file.write_text(self.file.read_text()
                             + '\n[roles.builder.context_sections]\nexclude = ["queues"]\n')
        self.assertIn("builder", Project(load(self.file), self.project.name, read_only=True).roles)
        self.receipt(self.drop())
        # Assigned but unreachable builder route matches no head, so both
        # preview and apply backfill only the worker head.
        plan = self.cli()["planned"]
        self.assertEqual(plan, dict(messages=1, acknowledgements=1, legacy_receipts=1))
        self.assertEqual(self.cli("--apply")["migrated"], plan)
        # A later builder head matches the unreachable route, so preview and
        # apply must refuse before any backfill without consuming the new head.
        self.drop("b", "builder")
        before = self.tree()
        self.cli(error="Cannot wake builder")
        self.cli("--apply", error="Cannot wake builder")
        self.assertEqual(self.tree(), before)

    def test_resolution_routes_are_project_specific(self):
        from mizu.project import initialize
        self.resolutions(1)
        config = self.file.read_text()
        self.add_builder(config[config.index("[queues.worker_resolutions]"):config.index("[queues.resolution_acks]")])
        shared = load(self.file)
        initialize(shared, "other", self.root / "source", self.goal, ["builder"], [])
        other = Project(shared, "other")
        other.set_control(paused=True)
        sample = Project(shared, self.project.name)
        for project in (other, sample):
            result = work_receipts.run(project, resolutions=True, apply=True)
            self.assertTrue(result["verified"])
            self.assertEqual(result["migrated"]["messages"], int(project is sample))
        sample.roles = other.roles
        with self.assertRaisesRegex(Denied, "Cannot wake worker"):
            work_receipts.run(sample, resolutions=True)

    def test_resolution_route_preflight(self):
        consumers = self.config.queue_consumers
        with (patch.dict(consumers, worker_resolutions=consumers["observer_ready"]),
              self.assertRaisesRegex(Denied, "queue_consumers.worker_resolutions")):
            work_receipts.run(self.project, resolutions=True)
        worker = self.config.roles["worker"]
        for role in (replace(worker, event_wakes=()),
                     replace(worker, capabilities=tuple(c for c in worker.capabilities if c != "queues"))):
            with patch.dict(self.config.roles, worker=role), self.assertRaisesRegex(Denied, "queue wake"):
                work_receipts.run(self.project, resolutions=True)
        config = self.file.read_text()
        start, end = config.index("[queues.worker_resolutions]"), config.index("[queues.notices]")
        self.file.write_text(config[:start] + config[end:])
        self.cli("--resolutions", error="work-resolution queue for assigned writer 'worker'")
        settings = self.base / "project.toml"
        settings.write_text('work_item_wait_resolution = "manual"\n' + settings.read_text())
        self.assertEqual(self.cli("--resolutions")["planned"], dict(messages=0, acknowledgements=0))

    def test_terminal_wake_requires_queues_section(self):
        from mizu import queue_facts
        self.drop("c", "reviewer")
        config = self.file.read_text()
        self.file.write_text(config + '\n[roles.worker.context_sections]\nexclude = ["queues"]\n')
        # A head that matches no route needs no wake: only the reviewer head
        # exists, so preview and apply succeed with nothing to backfill.
        self.assertEqual(self.cli()["planned"],
                         dict(messages=0, acknowledgements=0, legacy_receipts=0))
        self.assertTrue(self.cli("--apply")["verified"])
        worker_head = self.drop()
        mid, _ = message_for(self.native, QUEUE, worker_head)
        before = self.tree()
        self.cli(error="queue wake")
        self.cli("--apply", error="queue wake")
        self.assertEqual(self.tree(), before)
        self.assertIsNone(self.queues._message_by_id(mid))
        excluded = Project(load(self.file), self.project.name, read_only=True)
        self.assertFalse(queue_facts.due(excluded, "worker"))
        # Restoring the queues prompt section hands off: backfill verifies and wakes.
        self.file.write_text(config)
        self.assertEqual(self.cli()["planned"]["messages"], 1)
        self.assertTrue(self.cli("--apply")["verified"])
        restored = Project(load(self.file), self.project.name, read_only=True)
        self.assertTrue(queue_facts.due(restored, "worker"))

    def test_resolution_wake_requires_queues_section_manual(self):
        self.resolutions(1)
        config = self.file.read_text()
        start = config.index("[queue_consumers.worker_resolutions]")
        config = config[:start] + config[config.index("[queues.resolution_acks]"):]
        self.file.write_text(config)
        before = self.tree()
        for mode in ((), ("--apply",)):
            self.cli("--resolutions", *mode, error="queue_consumers.worker_resolutions")
        self.assertEqual(self.tree(), before)
        settings = self.base / "project.toml"
        settings.write_text('work_item_wait_resolution = "manual"\n' + settings.read_text())
        self.file.write_text(config + '\n[roles.worker.context_sections]\nexclude = ["queues"]\n')
        before = self.tree()
        self.cli("--resolutions", error="queue wake")
        self.cli("--resolutions", "--apply", error="queue wake")
        self.assertEqual(self.tree(), before)
        self.file.write_text(config)
        self.assertTrue(self.cli("--resolutions", "--apply")["verified"])
