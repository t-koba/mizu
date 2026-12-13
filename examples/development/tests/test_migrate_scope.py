"""Exercise the offline scope_digest migration against real history files."""
import contextlib
import hashlib
import io
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT.parents[1] / "tests"), str(DEVELOPMENT), *sys.path]):
    import support
    import migrate_scope as mig

from mizu import work_item_resolution
from mizu.errors import Denied
from mizu.fs import canonical, digest, write_json as real_write_json
from mizu.work_items import MAX_REVISIONS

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
        return {path.name: path.read_bytes() for path in self.directory(item).iterdir()}

    def legacy(self, item):
        """Return the exact expected files, then restore previous delivery fields."""
        expected = self.files(item)
        for name, raw in expected.items():
            record = json.loads(raw)
            if delivery := record.get("delivery"):
                scope = json.loads(expected[f"{delivery['binding_rev']}.json"]).get("scope")
                delivery["scope_digest"] = digest(canonical(scope)) if scope is not None else None
                real_write_json(self.directory(item) / name, record)
        support.forget_ledger(self.project.root)
        return expected

    def cli(self, *args, fails=False):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = mig.main([*self.args, *args])
        self.assertEqual(code, int(fails), err.getvalue())
        if not fails:
            return json.loads(out.getvalue())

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
        self.assertTrue(preview["repair_index"])
        self.assertEqual({item: self.files(item) for item in expected}, before)
        self.assertEqual(self.cli("--apply")["migrated"], {"items": 2, "revisions": 3, "retirements": 0})
        self.assertEqual({item: self.files(item) for item in expected}, expected)
        self.assertTrue(self.store.audit()["consistent"])
        self.assertEqual(self.cli(), {"project": self.project.name, "planned": [], "repair_index": False})

    def test_resolution_rehash_and_retry_in_either_order(self):
        waiter, _ = self.bound(SCOPE_B)
        target, snapshot = self.bound()
        self.transition(waiter, 3, "blocked", wait={"kind": "object_resolved",
                        "subject": {"type": "work_item", "id": target}})
        self.transition(target, 3, "done", snapshot_id=snapshot["id"])
        work_item_resolution.reconcile(self.project, "worker", limit=20)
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
        self.assertEqual(self.cli("--apply")["migrated"]["revisions"], 3)
        self.assertEqual(self.files(item), expected)

    def test_interruption_after_last_revision_before_index_repair(self):
        item, _ = self.bound()
        expected = self.legacy(item)
        with patch.object(mig.WorkItems, "audit", side_effect=Denied("interrupted")):
            self.cli("--apply", fails=True)
        temporary = self.directory(item) / ".new-abcdefgh"
        temporary.touch()
        self.assertEqual(self.cli(), {"project": self.project.name, "planned": [], "repair_index": True})
        self.assertTrue(temporary.exists())
        self.assertEqual(self.cli("--apply")["migrated"], {"items": 0, "revisions": 0, "retirements": 0})
        self.assertEqual(self.files(item), expected)
        self.assertTrue(self.store.audit()["consistent"])

    def retire(self, item, snapshot, start=3):
        directory = self.directory(item)
        template = json.loads((directory / f"{start}.json").read_bytes())
        previous = "doing"
        for rev in range(start + 1, MAX_REVISIONS):
            status = "open" if previous == "doing" else "doing"
            real_write_json(directory / f"{rev}.json", {**template, "rev": rev, "status": status,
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
        work_item_resolution.reconcile(self.project, "worker", limit=20)
        self.complete_retained(target, 4, snapshot)  # Proof still names the earlier drop.
        self.transition(middle, 5)
        self.transition(middle, 6, "doing", snapshot_id=delivery["id"])
        self.retire(middle, delivery, start=7)
        work_item_resolution.reconcile(self.project, "worker", limit=20)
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
        legacy_proof(outer, 3, mig.work_item_retirement.project(last, retirement))
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual({item: self.files(item) for item in expected}, expected)
        real_write_json(self.directory(middle) / "retirement.json", retirement)
        self.assertEqual(self.cli("--apply")["migrated"], {"items": 1, "revisions": 0, "retirements": 1})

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

        def interrupt(target, value):
            if target == path:
                raise Denied("interrupted")
            real_write_json(target, value)

        with patch.object(mig, "write_json", side_effect=interrupt):
            self.cli("--apply", fails=True)
        self.assertEqual(self.cli()["planned"], [{"item": item, "revisions": 0, "retirement": True}])
        self.assertEqual(self.cli("--apply")["migrated"], {"items": 1, "revisions": 0, "retirements": 1})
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
        original = path.read_bytes()
        real_write_json(path, {**json.loads(original), "verification_scope": "e" * 64})
        self.cli("--apply", fails=True)
        path.write_bytes(original)
        self.assertTrue(self.cli("--apply")["verified"])
        self.assertEqual(self.files(item), expected)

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


if __name__ == "__main__":
    unittest.main()
