"""Exercise the offline scope_digest migration against real history files."""
import contextlib
import hashlib
import io
import json
import shutil
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT.parents[1] / "tests"), str(DEVELOPMENT), *sys.path]):
    import support
    import migrate_history as mig

from mizu_development import lifecycle, open_pages
from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, digest, write_json as real_write_json
from mizu.work_items import MAX_REVISIONS, history_id, history_inventory

SCOPE_A = "Keep the CI cell timeout at 30 minutes."
SCOPE_B = "Raise the CI cell timeout to 60 minutes."


class MigrateScope(support.Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.project.set_control(paused=True, armed=False)
        self.args = ["--project-root", str(self.project.root), "--config", str(self.file)]
        self.serial = 0

    def snapshot(self, verified=True):
        self.serial += 1
        captured = self.project.snapshots.capture_files(self.project.workspace)
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run="run-1", outcome="continue",
            summary=f"Scope {self.serial}",
            verification={"passed": True, "code_digest": captured["code_digest"]} if verified else None)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def bound(self, scope=SCOPE_A, verified=True):
        snapshot = self.snapshot(verified)
        item = self.store.create(actor="worker", title="Item", **({"scope": scope} if scope else {}),
                                 idempotency_key=f"item-{self.serial}")["record"]["work_item"]["id"]
        self.transition(item, 1)
        self.transition(item, 2, snapshot_id=snapshot["id"])
        return item, snapshot

    def transition(self, item, rev, status="doing", **kwargs):
        return self.store.transition(item, actor="worker", expected_rev=rev, status=status, **kwargs)

    def directory(self, item):
        return self.project.root / "work-items" / item

    def files(self, item):
        if not self.directory(item).exists():
            slots = history_inventory(self.store.root, self.store.queues)[item]
            return {mig.NAMES[i]: canonical(self.store._history_record(item, i)) for i in slots}
        return {path.name: path.read_bytes() for path in self.directory(item).iterdir()}

    def export(self):
        root = self.store.root
        contents = {item: self.files(item) for item in history_inventory(root, self.store.queues)}
        for item, files in contents.items():
            self.directory(item).mkdir(parents=True)
            for name, raw in files.items():
                (self.directory(item) / name).write_bytes(raw)
        shutil.rmtree(root / "queues")
        support.forget_ledger(root)

    def legacy(self, item):
        """Return the exact expected files, then restore previous delivery fields."""
        if not self.directory(item).exists():
            self.export()
        expected = self.files(item)
        for name, raw in expected.items():
            record = json.loads(raw)
            if delivery := record.get("delivery"):
                scope = json.loads(expected[f"{delivery['binding_rev']}.json"]).get("scope")
                delivery["scope_digest"] = digest(canonical(scope)) if scope is not None else None
                real_write_json(self.directory(item) / name, record)
        return expected

    def cli(self, *args, fails=False):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = mig.main([*self.args, *args])
        self.assertEqual(code, int(fails), err.getvalue())
        return err.getvalue() if fails else json.loads(out.getvalue())

    def test_active_code_change_migrates_with_omitted_table_default(self):
        item, _ = self.bound()
        blocked = self.transition(item, 3, "blocked", wait={"kind": "code_change"})
        (self.project.workspace / "changed").write_text("new content")
        manual, head = self.bound()
        held = self.transition(manual, 3, "blocked", wait={"kind": "code_change"})
        self.export()
        (self.store.root / "project.toml").write_text('roles = ["worker"]\n')
        self.assertEqual(self.cli()["records"], 8)
        self.cli("--apply")
        migrated = mig.Project(self.config, "sample")
        fresh = migrated.work_items
        self.assertEqual(fresh.get(item), blocked)
        self.assertEqual(open_pages.page_ready(fresh, role_name="worker")["total"], 2)
        self.assertEqual(migrated.prepare_queues("worker"), 1)
        opened = fresh.get(item)
        self.assertEqual(opened["status"], "open")
        self.assertEqual(opened["wait_resolution"]["wait_rev"], blocked["rev"])
        self.assertEqual(opened["wait_resolution"]["evidence"]["snapshot_id"], head["id"])
        # A still-pending converted request uses the ordinary holder transition.
        self.assertEqual(fresh.get(manual), held)
        resumed = fresh.transition(manual, expected_rev=held["rev"], status="doing",
                                   actor="worker", reason="continue review")
        self.assertIsNone(resumed["wait"])
        self.assertNotIn("wait_resolution", resumed)
        self.assertEqual(resumed["delivery"], held["delivery"])
        for request, successor in ((blocked, opened), (held, resumed)):
            message = support.history_message(migrated, request["id"], successor["rev"])
            self.assertEqual(message["refs"], [history_id(request["id"], request["rev"])])
        pending = fresh.transition(item, expected_rev=opened["rev"], status="blocked",
                                   actor="worker", wait={"kind": "code_change"})
        self.assertEqual(pending["wait"]["digest"], migrated.snapshots.get()["code_digest"])
        self.assertEqual(open_pages.page_ready(fresh, role_name="worker")["total"], 2)

    def test_stopped_history_prefix_intent_and_conflict(self):
        item, _ = self.bound()
        self.export()
        root = self.store.root
        original = self.files(item)
        self.cli("--max-records", "2", "--apply", fails=True)
        link = self.directory(item) / "3.json"
        link.unlink()
        link.symlink_to("2.json")
        self.cli("--apply", fails=True)
        link.unlink()
        link.write_bytes(original[link.name])
        self.assertEqual(self.cli()["records"], 3)
        self.assertFalse((root / "queues").exists())

        publish = mig.QueueStore._publish

        def interrupt(store, message, *args, **kwargs):
            if store.root == root and message["seq"] == 2:
                raise Denied("interrupted")
            return publish(store, message, *args, **kwargs)

        with patch.object(mig.QueueStore, "_publish", interrupt):
            self.cli("--apply", fails=True)
        intent = root / "queues/intent.json"
        pending = intent.read_bytes()
        body = json.loads(pending)["message"]["body"]
        self.assertEqual(body["status"], "doing")
        self.assertNotIn("status", json.loads(body["record"]))
        self.cli(fails=True)
        self.assertEqual(intent.read_bytes(), pending)
        with patch.object(mig.Destination, "_append_history", side_effect=Denied("stop before next append")):
            self.cli("--apply", fails=True)
        self.assertEqual(self.cli()["existing"], 2)
        for name, raw in original.items():
            record = json.loads(raw)
            record.get("work_item", record)["title"] = "Different valid title"
            real_write_json(self.directory(item) / name, record)
        self.cli("--apply", fails=True)
        self.assertTrue(self.directory(item).exists())
        for name, raw in original.items():
            (self.directory(item) / name).write_bytes(raw)
        self.assertEqual(self.cli("--apply")["existing"], 2)
        self.assertEqual(self.files(item), original)
        self.assertEqual(self.cli("--apply")["existing"], 3)

    def test_preview_and_round_trip(self):
        scoped, snapshot = self.bound()
        self.transition(scoped, 3, "done", snapshot_id=snapshot["id"])
        unscoped, _ = self.bound(None)
        plain = self.store.create(actor="worker", title="Plain", idempotency_key="plain")["record"]["work_item"]["id"]
        self.transition(plain, 1)
        expected = {plain: self.files(plain), scoped: self.legacy(scoped), unscoped: self.legacy(unscoped)}
        before = {item: self.files(item) for item in expected}
        preview = self.cli()
        self.assertEqual({p["item"]: p["revisions"] for p in preview["planned"]}, {scoped: 2, unscoped: 1})
        self.assertEqual(preview["existing"], 0)
        self.assertEqual({item: self.files(item) for item in expected}, before)
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual({item: self.files(item) for item in expected}, expected)
        self.assertTrue(self.store.audit()["consistent"])
        self.assertEqual(self.cli()["existing"], preview["records"])

    def test_resolution_rehash_and_retry_in_either_order(self):
        waiter, _ = self.bound(SCOPE_B)
        target, snapshot = self.bound(None)
        self.transition(waiter, 3, "blocked", wait={"kind": "object_resolved",
                        "subject": {"type": "work_item", "id": target}})
        self.transition(target, 3, "done", snapshot_id=snapshot["id"])
        self.project.prepare_queues("worker")
        expected = {item: self.legacy(item) for item in (target, waiter)}
        path = self.directory(waiter) / "5.json"
        record = json.loads(path.read_bytes())
        proof = record["wait_resolution"]["evidence"]
        proof["digest"] = "f" * 64
        real_write_json(path, record)
        before = self.files(target)
        self.cli("--apply", fails=True)
        self.assertEqual(self.files(target), before)
        proof["digest"] = digest(before["4.json"])
        real_write_json(path, record)
        original = {target: before, waiter: self.files(waiter)}
        self.assertEqual(sum(p["revisions"] for p in self.cli()["planned"]), 5)
        for first in (target, waiter):
            if first == waiter:
                (self.store.root / "work-items.archive").rename(self.store.root / "work-items")
            for item in expected:
                for name, raw in (expected if item == first else original)[item].items():
                    (self.directory(item) / name).write_bytes(raw)
            self.assertTrue(self.cli("--apply")["verified"])
            self.assertEqual({item: self.files(item) for item in expected}, expected)

    def test_preflight_rejects_bad_binding_and_snapshot_before_writes(self):
        good, _ = self.bound()
        bad, _ = self.bound()
        self.legacy(good)
        self.legacy(bad)
        before = self.files(good)
        path = self.directory(bad) / "3.json"
        raw = path.read_bytes()
        for key in ("scope_digest", "code_digest"):
            record = json.loads(raw)
            record["delivery"][key] = "e" * 64
            real_write_json(path, record)
            self.cli(fails=True)
            self.cli("--apply", fails=True)
            self.assertEqual(self.files(good), before)
            self.assertEqual(json.loads(path.read_bytes()), record)

    def test_interrupted_inheritance_and_rebind(self):
        item, _ = self.bound()
        self.transition(item, 3, scope=SCOPE_B)
        second = self.snapshot()
        self.transition(item, 4, snapshot_id=second["id"])
        self.transition(item, 5, "done", snapshot_id=second["id"])
        expected = self.legacy(item)
        path = self.directory(item) / "4.json"
        inherited = json.loads(path.read_bytes())
        for interrupted in (False, True):
            if interrupted:
                (path.parent / "3.json").write_bytes(expected["3.json"])
            damaged = json.loads(canonical(inherited))
            damaged["delivery"]["scope_digest"] = digest(canonical(SCOPE_B))
            real_write_json(path, damaged)
            self.cli("--apply", fails=True)
        real_write_json(path, inherited)
        self.assertEqual(self.cli("--apply")["planned"][0]["revisions"], 3)
        self.assertEqual(self.files(item), expected)

    def test_interruption_after_last_revision_before_index_repair(self):
        item, _ = self.bound()
        expected = self.legacy(item)
        with patch.object(mig.WorkItems, "audit", side_effect=Denied("interrupted")):
            self.cli("--apply", fails=True)
        self.assertEqual(self.cli()["existing"], 3)
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual(self.files(item), expected)
        self.assertTrue(self.store.audit()["consistent"])

    def retire(self, item, snapshot, start=3):
        template = self.store._history_record(item, start)
        previous = "doing"
        for rev in range(start + 1, MAX_REVISIONS):
            status = "open" if previous == "doing" else "doing"
            self.store._append_history(item, rev, {**template, "rev": rev, "status": status,
                            "holder": "worker" if status == "doing" else None,
                            "transition": {"from": previous, "to": status}})
            previous = status
        self.transition(item, MAX_REVISIONS - 1, snapshot_id=snapshot["id"])
        self.transition(item, MAX_REVISIONS, "dropped", reason="Retire exhausted tracking")

    def retirement(self, item):
        directory = self.directory(item)
        seed = json.loads((directory / "create.json").read_bytes())["work_item"]
        old = hashlib.sha256(canonical(seed) + b"\n")
        for rev in range(2, MAX_REVISIONS + 1):
            old.update((directory / f"{rev}.json").read_bytes() + b"\n")
        return {**json.loads((directory / "retirement.json").read_bytes()), "chain_sha256": old.hexdigest()}

    def test_nested_proofs_through_retirement(self):
        target, snapshot = self.bound()
        middle, delivery = self.bound()
        outer = self.store.create(actor="worker", title="Outer", idempotency_key="outer")["record"]["work_item"]["id"]
        for waiter, rev, subject in ((outer, 1, middle), (middle, 3, target)):
            self.transition(waiter, rev, "blocked", wait={"kind": "object_resolved",
                            "subject": {"type": "work_item", "id": subject}})
        self.transition(target, 3, "dropped", reason="Pending acceptance")
        self.project.prepare_queues("worker")
        self.complete_retained(target, 4, snapshot)  # Proof still names the earlier drop.
        self.transition(middle, 5)
        self.transition(middle, 6, "doing", snapshot_id=delivery["id"])
        self.retire(middle, delivery, start=7)
        self.project.prepare_queues("worker")
        expected = {item: self.legacy(item) for item in (target, middle, outer)}

        def legacy_proof(item, rev, terminal):
            path = self.directory(item) / f"{rev}.json"
            record = json.loads(path.read_bytes())
            record["wait_resolution"]["evidence"]["digest"] = digest(canonical(terminal))
            real_write_json(path, record)

        legacy_proof(middle, 5, json.loads(self.files(target)["4.json"]))
        retirement = self.retirement(middle)
        real_write_json(self.directory(middle) / "retirement.json", retirement)
        last = json.loads(self.files(middle)[f"{MAX_REVISIONS}.json"])
        legacy_proof(outer, 3, lifecycle.replay_retirement(last, retirement, retirement["chain_sha256"]))
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual({item: self.files(item) for item in expected}, expected)


    def test_retirement_validation_and_interrupted_hash_update(self):
        item, snapshot = self.bound()
        self.retire(item, snapshot)
        expected = self.legacy(item)
        path = self.directory(item) / "retirement.json"
        retirement = self.retirement(item)
        for key in ("chain_sha256", "request_sha256"):
            real_write_json(path, {**retirement, key: "f" * 64})
            self.cli("--apply", fails=True)
        real_write_json(path, retirement)
        self.assertEqual(self.cli()["planned"],
                         [{"item": item, "revisions": MAX_REVISIONS - 2, "retirement": True}])

        # Simulate interruption of the former in-place scope migration.
        for name, raw in expected.items():
            if name != "retirement.json":
                (path.parent / name).write_bytes(raw)
        self.assertEqual(self.cli("--apply")["planned"], [{"item": item, "revisions": 0, "retirement": True}])
        self.assertEqual(self.files(item), expected)

    def test_implicit_done_proofs_use_exact_terminal(self):
        pairs = {}
        for shape in ("legacy", "missing_key", "no_delivery"):
            target, snapshot = self.bound(None)
            waiter, _ = self.bound()
            self.transition(waiter, 3, "blocked", wait={"kind": "object_resolved",
                            "subject": {"type": "work_item", "id": target}})
            self.transition(target, 3, "done", snapshot_id=snapshot["id"])
            self.project.prepare_queues("worker")
            pairs[shape] = target, waiter
        self.export()
        expected = {}
        for shape, (target, waiter) in pairs.items():
            directory = self.directory(target)
            if shape == "no_delivery":
                for rev in range(2, 5):
                    path = directory / f"{rev}.json"
                    record = json.loads(path.read_bytes())
                    for key in ("delivery_schema", "delivery", "delivered_tree", "verification_scope"):
                        del record[key]
                    if rev >= 3:  # Scope change instead of a delivery binding.
                        record["scope"] = SCOPE_B
                    real_write_json(path, record)
            terminal = directory / "4.json"
            expected[target] = terminal.read_bytes()
            if shape == "legacy":
                self.legacy(target)
            done = json.loads(terminal.read_bytes())
            path = self.directory(waiter) / "5.json"
            resolution = json.loads(path.read_bytes())
            proof = resolution["wait_resolution"]["evidence"]
            proof["digest"] = digest(canonical(done))
            del done["completion_policy"], done["completion_evidence"]
            real_write_json(terminal, done)
            if shape != "no_delivery":
                # Neither form of the delivered target had an explicit policy.
                real_write_json(path, resolution)
                self.cli("--apply", fails=True)
                self.assertFalse((self.store.root / "queues").exists())
            proof["digest"] = digest(terminal.read_bytes())
            real_write_json(path, resolution)
        self.assertTrue(self.cli("--apply")["verified"])
        for target, waiter in pairs.values():
            self.assertEqual(self.files(target)["4.json"], expected[target])
            proof = json.loads(self.files(waiter)["5.json"])["wait_resolution"]["evidence"]
            self.assertEqual(proof["digest"], digest(expected[target]))
        target, _ = pairs["no_delivery"]
        self.assertNotIn("delivery", json.loads(self.files(target)["4.json"]))

    def test_explicit_holder_preserved(self):
        item, snapshot = self.bound()
        holder = self.transition(item, 3, "done", snapshot_id=snapshot["id"])
        self.export()
        holder.update(snapshot_id=None, verification=None, delivered_tree=None,
                      completion_policy="holder_attestation_v1",
                      completion_evidence={"statement": "holder confirms"})
        real_write_json(self.directory(item) / "4.json", holder)
        expected = self.legacy(item)
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual(self.files(item), expected)

    def complete_retained(self, item, rev, snapshot):
        from mizu import acceptance
        bound = {"commands": ["check"], "execution": "1" * 64,
                 "environment": "2" * 64, "image": "sha256:" + "3" * 64}
        value = {"schema": 1, "code_digest": snapshot["code_digest"], "scope": bound,
                 "producer": {"kind": "verify", "id": "4" * 32, "run": "4" * 32},
                 "passed": True, "commands": [{"id": "5" * 32, "exit_code": 0, "reason": "exited"}]}
        receipt_id = acceptance._retain(self.project.root, value)
        proof = {"source": "retained_acceptance", "receipt_id": receipt_id,
                 "passed": True, "code_digest": snapshot["code_digest"]}
        with patch("mizu.acceptance._current_scope", return_value=bound):
            closed = self.transition(item, rev, "done", snapshot_id=snapshot["id"], reason="Accepted")
        self.assertEqual(closed["verification"], proof)
        scope_digest = digest(canonical(bound))
        self.assertEqual(closed["verification_scope"], scope_digest)

    def test_retained_acceptance_done_keeps_verification_scope(self):
        item, snapshot = self.bound(verified=False)
        self.complete_retained(item, 3, snapshot)
        expected = self.legacy(item)
        path = self.directory(item) / "4.json"
        done = json.loads(path.read_bytes())
        for key in ("completion_policy", "completion_evidence"):
            real_write_json(path, {k: v for k, v in done.items() if k != key})
            self.cli("--apply", fails=True)
        del done["completion_policy"], done["completion_evidence"]
        real_write_json(path, {**done, "verification_scope": "e" * 64})
        self.cli("--apply", fails=True)
        real_write_json(path, done)
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual(self.files(item), expected)

    def test_audit_queued_counts_implicit_and_rejects_invalid_without_writes(self):
        target, snapshot = self.bound(None)
        waiter, _ = self.bound()
        self.transition(waiter, 3, "blocked", wait={"kind": "object_resolved",
                        "subject": {"type": "work_item", "id": target}})
        self.transition(target, 3, "done", snapshot_id=snapshot["id"])
        support.corrupt_history_record(
            self.project, target, 4,
            mutate=lambda rec: {k: v for k, v in rec.items()
                                if k not in ("completion_policy", "completion_evidence")})
        # The implicit event fits, but staging must enforce the physical
        # event bound again after adding the explicit completion contract.
        size = len(canonical(self.store._history_record(target, 4)))
        with patch("mizu.work_items.PREVIEW_BYTES", size):
            with self.assertRaisesRegex(LimitExceeded, "event exceeds byte bound"):
                mig.audit_queued(self.store, 100)
        other, second = self.bound()
        self.transition(other, 3, "done", snapshot_id=second["id"])
        self.project.prepare_queues("worker")
        self.assertTrue(self.store.audit()["consistent"])

        def files():
            return {p: digest(p.read_bytes()) for p in self.store.root.rglob("*") if p.is_file()}

        before = files()
        result = self.cli("--audit-queued")
        self.assertEqual(result["implicit_done"], 1)
        self.assertEqual(result["affected_resolutions"], 1)
        self.assertEqual(result["notice_heads"], 2)  # Excludes the explicit done head.
        outer_reads = result["records"] + result["items"]  # Includes retirement probes.
        error = self.cli("--audit-queued", "--max-records", str(outer_reads), fails=True)
        self.assertIn("read budget exceeded", error)
        self.assertEqual(files(), before)

        # Change only the object digest, leaving the valid ledger warm.
        path = support.history_message_path(self.project, waiter, 5)
        message = json.loads(path.read_bytes())
        record = json.loads(message["body"]["record"])
        record["wait_result"]["evidence"]["digest"] = "f" * 64
        message["body"]["record"] = canonical(record).decode()
        path.write_bytes(canonical(message))
        before = files()
        self.assertIn("Object resolution digest mismatch", self.cli("--audit-queued", fails=True))
        self.assertEqual(files(), before)

    def test_requires_stopped_paused_native_project(self):
        item, _ = self.bound()
        self.legacy(item)
        before = self.files(item)
        self.project.set_control(paused=False)
        self.cli("--apply", fails=True)
        self.project.set_control(paused=True)
        marker = self.project.root / "smoke-ownership.json"
        marker.touch()
        self.cli("--apply", fails=True)
        marker.unlink()
        linked = self.root / "linked"
        linked.symlink_to(self.project.root, target_is_directory=True)
        self.cli("--project-root", str(linked), "--apply", fails=True)
        self.assertEqual(self.files(item), before)

    def implicit(self, *, matching=True):
        item, snapshot = self.bound(None)
        self.transition(item, 3, "done", snapshot_id=snapshot["id"])
        expected = self.store._history_record(item, 4)
        message = support.corrupt_history_record(
            self.project, item, 4, mutate=lambda rec: {k: v for k, v in rec.items()
                                                      if k not in ("completion_policy", "completion_evidence")})
        store = mig.QueueStore(self.project.root, self.store.queues)
        number = store._id_pointer(history_id(item, 4))["operation"]
        operation = store.root / store._operation_name(mig.HISTORY_QUEUE, number)
        if matching:
            fact = json.loads(operation.read_bytes())
            fact["fingerprint"] = store._fingerprint(json.loads(message.read_bytes()))
            operation.write_bytes(canonical(fact))
        return item, message, operation, expected

    def test_upgrade_queued_resumes_between_operation_and_message(self):
        item, message, operation, expected = self.implicit()
        root = self.store.root
        (root / "work-items.archive").mkdir()
        self.store.audit(repair=True)
        old = json.loads(message.read_bytes())
        fact = json.loads(operation.read_bytes())

        def unaffected():
            return {p: digest(p.read_bytes()) for p in (root / "queues").rglob("*")
                    if p.is_file() and p not in (message, operation)}

        before = unaffected()
        replace = mig.os.replace

        def stop(source, destination):
            if destination == message:
                raise OSError("interrupted")
            replace(source, destination)

        (root / mig.SCRATCH).write_bytes(mig.HEADER + b"[")  # interrupted draft
        with patch.object(mig.os, "replace", stop):
            self.cli("--upgrade-queued", fails=True)
        self.assertEqual(message.read_bytes(), canonical(old))
        self.assertNotEqual(operation.read_bytes(), canonical(fact))
        with self.assertRaisesRegex(Denied, "Interrupted"):
            self.store._history_record(item, 4)
        self.project.set_control(paused=False)
        self.assertIn("Pause", self.cli("--upgrade-queued", fails=True))
        self.project.set_control(paused=True)
        self.assertIn("journal", self.cli("--upgrade-queued", "--max-records", "200", fails=True))
        self.assertEqual(message.read_bytes(), canonical(old))
        message.write_bytes(canonical({**old, "at": "2000-01-01T00:00:00Z"}))
        self.assertIn("destination mismatch", self.cli("--upgrade-queued", fails=True))
        message.write_bytes(canonical(old))
        upgraded = self.cli("--upgrade-queued")
        self.assertEqual(upgraded["upgraded"], 1)
        self.assertTrue(upgraded["verified"])
        self.assertEqual(self.store._history_record(item, 4), expected)
        new = json.loads(message.read_bytes())
        self.assertEqual(new, {**old, "body": new["body"]})
        fingerprint = mig.QueueStore(root, self.store.queues)._fingerprint(new)
        self.assertEqual(operation.read_bytes(), canonical({**fact, "fingerprint": fingerprint}))
        self.assertEqual(unaffected(), before)
        self.assertTrue(self.store.audit()["consistent"])
        support.forget_ledger(root)
        self.assertEqual(self.cli("--upgrade-queued")["upgraded"], 0)
        self.assertTrue(self.store.audit()["consistent"])

    def test_upgrade_queued_rejects_mismatched_operation(self):
        _, message, operation, _ = self.implicit(matching=False)
        before = message.read_bytes(), operation.read_bytes()
        self.assertIn("fingerprint", self.cli("--upgrade-queued", fails=True))
        self.assertEqual((message.read_bytes(), operation.read_bytes()), before)

    def test_upgrade_queued_refuses_live_notice_without_writes(self):
        target, _, _, _ = self.implicit()
        waiter, _ = self.bound()
        self.transition(waiter, 3, "blocked", wait={"kind": "object_resolved",
                        "subject": {"type": "work_item", "id": target}})
        self.project.prepare_queues("worker")

        def files():
            return {p: digest(p.read_bytes()) for p in self.store.root.rglob("*") if p.is_file()}

        before = files()
        self.assertIn("live notice", self.cli("--upgrade-queued", fails=True))
        self.assertEqual(files(), before)


if __name__ == "__main__":
    unittest.main()
