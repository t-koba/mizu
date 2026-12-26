"""Stopped live-notice builder and non-consuming terminal queue diagnostics."""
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
from mizu.fs import lock, write_json
from mizu.kernel.queues import QueueStore
from mizu.message_acks import Source
from mizu.project import Project
from mizu_development import lifecycle
from mizu_development.finish import progress_record
from mizu_development.work_history import HISTORY_RETIREMENT_ORDINAL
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
        self.project.set_control(paused=True)
        self.fragment = (DEV / "work_notices.toml").read_text()
        self.file.write_text(self.file.read_text() + "\n" + self.fragment)
        self.native = Project(load(self.file), self.project.name, read_only=True).work_items
        self.queues = QueueStore(self.base, self.native.queues)

    def drop(self, key="a", actor="worker"):
        seed = self.store.create(actor=actor, idempotency_key=key, title=key)["record"]["work_item"]
        return self.store.transition(seed["id"], expected_rev=1, status="dropped", actor=actor, reason="bye")

    def cli(self, *args, error=None):
        with contextlib.redirect_stdout(io.StringIO()) as output, contextlib.redirect_stderr(io.StringIO()) as err:
            code = work_receipts.main(["--config", str(self.file), "--project-root", str(self.base), *args])
        if error is not None:
            self.assertEqual(code, 1, output.getvalue())
            self.assertIn(error, err.getvalue())
        else:
            self.assertEqual(code, 0, err.getvalue())
            return json.loads(output.getvalue())

    def without_queue_context(self, config):
        # These tests isolate work-notice reachability from cached-CI wake
        # admission, whose configured readers must always receive queue context.
        route = 'ci_wake_queue = "ci_wake_observations"'
        self.assertEqual(config.count(route), 1)
        return (config.replace(route, 'ci_wake_queue = ""', 1)
                + '\n[roles.worker.context_sections]\nexclude = ["queues"]\n')

    def tree(self):
        return {p: p.read_bytes() if p.is_file() else None for p in self.base.rglob("*")}

    def test_preview_apply_builds_live_notices_without_inheritance(self):
        first, second = self.drop(), self.drop("b")
        self.drop("c", "reviewer")
        before = self.tree()
        plan = self.cli()["planned"]
        self.assertEqual(plan, 2)
        self.assertEqual(self.tree(), before)
        self.assertEqual(self.cli("--apply")["built"], plan)
        self.assertEqual(self.cli("--apply")["built"], 0)
        self.project.set_control(paused=False)
        before = self.tree()
        role = self.cli("--report")["roles"]["worker"]
        self.assertEqual((role["pending"], role["acknowledged"], role["missing"]), (2, 0, 0))
        for head in (first, second):
            report = self.cli("--report", "--item", head["id"])
            self.assertEqual(report["acknowledgements"], {"worker": {QUEUE: False}})
        self.assertEqual(self.tree(), before)
        self.assertEqual(sorted(m["body"]["item"] for m in self.queues.pending(QUEUE, "role:worker")["messages"]),
                         sorted([first["id"], second["id"]]))
        self.cli("--apply", error="Pause")

    def test_live_ack_is_reported_not_built(self):
        head = self.drop()
        self.assertEqual(self.cli()["planned"], 1)
        self.assertEqual(self.cli("--apply")["built"], 1)
        mid, body = message_for(self.native, QUEUE, head)
        message = self.queues._message_by_id(mid)
        source = Source.bind(message, "terminal_acks")
        self.assertTrue(source.append(self.queues, "worker", source.token("worker")))
        role = self.cli("--report")["roles"]["worker"]
        self.assertEqual((role["pending"], role["acknowledged"], role["missing"]), (0, 1, 0))
        self.assertEqual(self.cli("--report", "--item", head["id"])["acknowledgements"],
                         {"worker": {QUEUE: True}})
        # Rebuilding reports the live acknowledgement without creating anything.
        self.assertEqual(self.cli()["planned"], 0)
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertFalse(self.queues.pending(QUEUE, "role:worker")["messages"])

        new = self.fragment.split("[queues.terminal_acks]")[0].replace(QUEUE, "another")
        self.file.write_text(self.file.read_text() + new)
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual(self.cli("--report", "--item", head["id"])["acknowledgements"],
                         {"worker": {QUEUE: True, "another": False}})

    def test_retired_directories_are_refused(self):
        self.drop()
        for name in ("work-item-receipts", "work-item-receipts.backup"):
            target = self.base / name
            target.mkdir(parents=True, exist_ok=True)
            before = self.tree()
            for args in ((), ("--apply",), ("--report",), ("--resolutions",),
                         ("--resolutions", "--apply"), ("--resolutions", "--report")):
                self.cli(*args, error=f"Retired {name}")
            self.assertEqual(self.tree(), before)
            target.rmdir()
            target.symlink_to("absent")
            self.cli("--apply", error=f"Retired {name}")
            target.unlink()

    def test_interruption_recovers_only_preflighted_message(self):
        head = self.drop()
        with patch.object(QueueStore, "_publish", side_effect=OSError("interrupted")):
            self.cli("--apply", error="interrupted")
        before = self.tree()
        self.cli("--report", error="awaits recovery")
        config = self.file.read_text()
        self.file.write_text(self.without_queue_context(config))
        self.cli("--apply", error="queue wake")
        self.file.write_text(config)
        self.assertEqual(self.tree(), before)
        self.assertEqual(self.cli("--apply")["built"], 1)
        mid, _ = message_for(self.native, QUEUE, head)
        self.assertIsNotNone(self.queues._message_by_id(mid))

    def mark_intent(self):
        message = json.loads((self.base / "queues/intent.json").read_bytes())["message"]
        write_json(self.base / "work-receipt-append.json", self.queues._fingerprint(message))

    def test_apply_never_recovers_marked_ack(self):
        head = self.drop()
        self.cli("--apply")
        mid, _ = message_for(self.native, QUEUE, head)
        source = Source.bind(self.queues._message_by_id(mid), "terminal_acks")
        with patch.object(QueueStore, "_publish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                source.append(self.queues, "worker", source.token("worker"))
        self.mark_intent()
        before = self.tree()
        self.cli("--apply", error="awaits recovery")
        self.assertEqual(self.tree(), before)

    def test_apply_refuses_unrelated_interrupted_append(self):
        mid, body = message_for(self.native, QUEUE, self.drop())
        with patch.object(QueueStore, "_publish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.queues.append(QUEUE, {**body, "detail": "other"}, "host", id=mid)
        before = self.tree()
        self.cli("--apply", error="awaits recovery")
        self.assertEqual(self.tree(), before)

        self.mark_intent()
        before = self.tree()
        self.cli("--apply", error="awaits recovery")
        self.assertEqual(self.tree(), before)

    def test_conflicting_live_content_is_not_repaired(self):
        head = self.drop()
        self.drop("b")
        mid, body = message_for(self.native, QUEUE, head)
        self.assertIsNone(self.queues._message_by_id(mid))
        self.queues.append(QUEUE, {**body, "detail": "wrong"}, "host", id=mid)
        before = self.tree()
        self.cli("--apply", error="different content")
        self.assertEqual(self.tree(), before)
        with lock(self.base / "locks/queues.lock"):
            self.cli("--report", error="Already running")

    def test_wrong_ack_binding_is_not_pending_or_repaired(self):
        head = self.drop()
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
        with patch("mizu_development.work_history.MAX_REVISIONS", 2), \
            patch("mizu_development.work_queue_store.MAX_REVISIONS", 2):
            self.store.transition(seed["id"], expected_rev=1, status="doing", actor="worker")
            head = self.store.transition(seed["id"], expected_rev=2, status="dropped", actor="worker", reason="bye")
            original = history_record(self.project, head["id"], HISTORY_RETIREMENT_ORDINAL)
            corrupt_history_record(self.project, head["id"], HISTORY_RETIREMENT_ORDINAL,
                                   lambda value: {**value, "chain_sha256": "f" * 64})
            before = self.tree()
            self.cli("--apply", error="retirement binding")
            self.assertEqual(self.tree(), before)
            corrupt_history_record(self.project, head["id"], HISTORY_RETIREMENT_ORDINAL,
                                   record=original)
            self.assertEqual(self.cli("--apply")["built"], 1)

    def test_refuse_interrupted_notice_for_reopened_completion(self):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run="run-1", outcome="done", summary="Snapshot",
            verification={"passed": True, "code_digest": captured["code_digest"], "run": "run-1"})
        self.project.snapshots.publish(snapshot)
        seed = self.store.create(actor="worker", idempotency_key="a", title="a")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], snapshot["id"])
        head = self.store.transition(seed["id"], expected_rev=3, status="done", actor="worker",
                                     reason="Done", snapshot_id=snapshot["id"])
        self.store.append_successor(seed["id"], expected_rev=4,
            build=lambda current: lifecycle.reopen(current, "operator", "Reassess"))
        self.assertEqual(self.cli()["planned"], 0)
        mid, body = message_for(self.native, QUEUE, head)
        with patch.object(QueueStore, "_publish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.queues.append(QUEUE, body, "host", id=mid)
        self.mark_intent()
        before = self.tree()
        self.cli("--apply", error="awaits recovery")
        self.assertEqual(self.tree(), before)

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
        with patch("mizu_development.work_notices._plan", return_value=None):
            self.project.prepare_queues("worker")
        return sorted(f"{key}:{self.store.get(key)['wait_resolution']['wait_rev']}" for key in ids)

    def test_resolution_build_requires_current_snapshot_and_plans_all_notices(self):
        tokens = self.resolutions(2)
        progress = progress_record(self.project.snapshots.get(), "worker", self.config.limits.progress_signals,
                                   {}, "wait", ready_work=True, ready_work_signature=None,
                                   ready_inventory={"status": "unknown"})
        self.publish(progress)
        self.assertEqual(self.project.snapshots.get()["progress"], progress)
        before = self.tree()
        plan = self.cli("--resolutions")["planned"]
        self.assertEqual(plan, 2)
        self.assertEqual(before, self.tree())
        with patch.object(QueueStore, "_publish", side_effect=OSError("interrupted")):
            self.cli("--resolutions", "--apply", error="interrupted")
        self.cli("--resolutions", "--report", error="awaits recovery")
        self.assertEqual(self.cli("--resolutions", "--apply")["built"], plan)
        self.assertEqual(self.cli("--resolutions", "--apply")["built"], 0)
        self.project.set_control(paused=False)
        for token in tokens:
            detail = self.cli("--resolutions", "--report", "--item", token.split(":")[0])
            self.assertEqual(detail["acknowledgements"], {"worker": {"worker_resolutions": False}})

    def add_builder(self, route):
        config = self.file.read_text()
        writer = config[config.index("[roles.worker]"):config.index("[roles.searcher]")]
        self.file.write_text(config + "\n" + route.replace("worker", "builder")
                             + writer.replace("[roles.worker]", "[roles.builder]"))

    def test_terminal_routes_are_project_specific(self):
        self.add_builder(self.fragment.split("[queues.terminal_acks]")[0])
        self.drop()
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
        self.assertEqual(plan, 1)
        self.assertEqual(self.cli("--apply")["built"], plan)

    def test_assigned_unrelated_builder_needs_no_wake_unless_matching(self):
        self.add_builder(self.fragment.split("[queues.terminal_acks]")[0])
        settings = self.base / "project.toml"
        settings.write_text(settings.read_text().replace(
            'roles = ["worker", "searcher", "reviewer", "reporter", "consult"]',
            'roles = ["worker", "searcher", "reviewer", "reporter", "consult", "builder"]'))
        self.file.write_text(self.file.read_text()
                             + '\n[roles.builder.context_sections]\nexclude = ["queues"]\n')
        self.assertIn("builder", Project(load(self.file), self.project.name, read_only=True).roles)
        self.drop()
        # Assigned but unreachable builder route matches no head, so both
        # preview and apply build only the worker head.
        plan = self.cli()["planned"]
        self.assertEqual(plan, 1)
        self.assertEqual(self.cli("--apply")["built"], plan)
        # A later builder head matches the unreachable route, so preview and
        # apply must refuse before any build without consuming the new head.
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
            self.assertEqual(result["built"], int(project is sample))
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
        removed = {"queues.worker_resolutions", "queues.worker_resolutions.schema",
                   "queue_consumers.worker_resolutions", "queues.resolution_acks",
                   "queues.resolution_acks.schema"}
        kept = []
        section = None
        for line in config.splitlines(keepends=True):
            header = line.partition("#")[0].strip()
            if header.startswith("[") and header.endswith("]"):
                section = header[1:-1]
            if section not in removed:
                kept.append(line)
        self.file.write_text("".join(kept))
        self.cli("--resolutions", error="work-resolution queue for assigned work manager 'worker'")
        settings = self.base / "project.toml"
        settings.write_text('work_item_wait_resolution = "manual"\n' + settings.read_text())
        self.assertEqual(self.cli("--resolutions")["planned"], 0)

    def test_terminal_wake_requires_queues_section(self):
        from mizu import queue_facts
        self.drop("c", "reviewer")
        config = self.file.read_text()
        self.file.write_text(self.without_queue_context(config))
        # A head that matches no route needs no wake: only the reviewer head
        # exists, so preview and apply succeed with nothing to build.
        self.assertEqual(self.cli()["planned"], 0)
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
        # Restoring the queues prompt section hands off: build verifies and wakes.
        self.file.write_text(config)
        self.assertEqual(self.cli()["planned"], 1)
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
        self.file.write_text(self.without_queue_context(config))
        before = self.tree()
        self.cli("--resolutions", error="queue wake")
        self.cli("--resolutions", "--apply", error="queue wake")
        self.assertEqual(self.tree(), before)
        self.file.write_text(config)
        self.assertTrue(self.cli("--resolutions", "--apply")["verified"])
