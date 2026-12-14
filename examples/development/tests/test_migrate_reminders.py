"""Exercise the legacy reminder migration against real files and queues."""
import contextlib
import io
import json
import shutil
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT.parents[1] / "tests"), str(DEVELOPMENT), *sys.path]):
    import support
    import migrate_reminders as mig
    import migrate_history as hist

AT = "2026-01-02T00:00:00+09:00"


class MigrateReminders(support.Fixture):
    def setUp(self):
        super().setUp()
        queues = (DEVELOPMENT / "queues.toml").read_text()
        self.base = self.file.read_text() + "\n"
        self.queue = queues[queues.index("[queues.worker_reminders]"):]
        self.file.write_text(self.base + self.queue)
        self.project = mig.Project(mig.load(self.file), self.project.name)
        self.project.set_control(paused=True, armed=False)
        self.args = ["--project-root", str(self.project.root), "--config", str(self.file)]

    def export_legacy(self):
        """Dump queue history to work-items/ files, then drop queues and index."""
        from mizu.fs import canonical
        from mizu.work_items import history_inventory
        store, root = self.project.work_items, self.project.root
        staged = {item: {ordinal: canonical(store._history_record(item, ordinal))
                         for ordinal in slots}
                  for item, slots in history_inventory(root, store.queues).items()}
        for item, files in staged.items():
            directory = root / "work-items" / item
            directory.mkdir(parents=True)
            for ordinal, raw in files.items():
                (directory / hist.NAMES[ordinal]).write_bytes(raw)
        shutil.rmtree(root / "queues")
        support.forget_ledger(root)

    def deadline(self, status, **extra):
        store = self.project.work_items
        created = store.create(idempotency_key=status, title=status, actor="worker")
        key = created["record"]["work_item"]["id"]
        rec = store.transition(key, expected_rev=1, status="doing", actor="worker")
        if status == "blocked":
            rec = store.transition(key, expected_rev=2, status=status, actor="worker")
        self.export_legacy()
        tail = self.project.root / "work-items" / key / hist.NAMES[rec["rev"]]
        item = json.loads(tail.read_bytes())
        item["wait"] = {"kind": "deadline", "at": AT, **extra}
        tail.write_bytes(json.dumps(item, sort_keys=True).encode() + b"\n")
        return tail, item

    def cli(self, *args, fails=False):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = mig.main([*self.args, *args])
        self.assertEqual(code, int(fails), err.getvalue())
        return err.getvalue() if fails else json.loads(out.getvalue())

    def history_cli(self, *args, fails=False):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = hist.main([*self.args, *args])
        self.assertEqual(code, int(fails), err.getvalue())
        return err.getvalue() if fails else json.loads(out.getvalue())

    def test_crash_on_both_sides_of_tail_write(self):
        tail, item = self.deadline("blocked")
        previous = (tail.parent / hist.NAMES[2]).read_bytes()
        plan, = self.cli()["planned"]
        lookup = self.project.kernel_queues._message_by_id
        self.assertIsNone(lookup(plan["id"]))
        self.assertEqual(json.loads(tail.read_bytes()), item)
        # Exit without unwinding the queue context: even an exception would
        # otherwise hide the crash window. Rerun retries the same idempotent id.
        for written in (False, True):
            script = f"""
import os, migrate_reminders as mig
write = mig.write_json
def interrupt(path, value):
    if {written}:
        write(path, value)
    os._exit(42)
mig.write_json = interrupt
mig.main()
"""
            result = subprocess.run([sys.executable, "-B", "-c", script, *self.args, "--apply"],
                                    cwd=DEVELOPMENT, timeout=30)
            self.assertEqual(result.returncode, 42)
            self.assertEqual(json.loads(tail.read_bytes()), dict(item, wait=None) if written else item)
            self.assertEqual(self.cli()["planned"], [] if written else [plan])
            message = lookup(plan["id"])
            self.assertEqual((message["queue"], message["author"], message["deliver_at"], message["seq"]),
                             ("worker_reminders", "host", AT, 1))
            self.assertEqual(message["body"], {"text": plan["text"]})
            self.assertIn(item["id"], plan["text"])
        result = subprocess.run([sys.executable, "-B", mig.__file__, *self.args, "--apply"],
                                capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["migrated"], 0)
        self.assertEqual(json.loads(tail.read_bytes()), dict(item, wait=None))
        self.assertEqual(lookup(plan["id"]), message)
        self.assertEqual((tail.parent / hist.NAMES[2]).read_bytes(), previous)
        # Reminder conversion runs before history migration on the legacy tree.
        self.assertEqual(self.history_cli()["records"], 3)
        self.assertTrue(self.history_cli("--apply")["verified"])
        record = self.project.work_items._history_record(item["id"], 3)
        self.assertIsNone(record["wait"])

    def test_grants_and_pause_before_apply(self):
        tail, item = self.deadline("doing")
        for grant in ('wake = ["role:worker"]', 'read = ["role:worker"]', ', "host"'):
            self.file.write_text(self.base + self.queue.replace(grant, ""))
            self.cli("--apply", fails=True)
        self.file.write_text(self.base + self.queue)
        self.project.set_control(paused=False)
        self.cli("--apply", fails=True)
        self.assertEqual(json.loads(tail.read_bytes()), item)
        self.project.set_control(paused=True)
        self.assertEqual(self.cli("--apply")["migrated"], 1)
        self.assertEqual(json.loads(tail.read_bytes()), dict(item, wait=None))
        self.assertEqual(self.cli("--apply")["migrated"], 0)

    def test_conflicting_message_cannot_clear_wait(self):
        tail, item = self.deadline("doing")
        plan, = self.cli()["planned"]
        self.project.kernel_queues.append(plan["queue"], {"text": plan["text"]}, "host",
                                          id=plan["id"], deliver_at="2026-01-02T00:00:00+00:00")
        self.cli("--apply", fails=True)
        self.assertEqual(json.loads(tail.read_bytes()), item)

    def test_deadline_smoke_refs_merged_into_item(self):
        R1, R2, R3 = "a" * 32, "b" * 32, "c" * 32
        tail, item = self.deadline("doing", smoke_refs=[R1, R2])
        # Item already pins R2/R3: merge must dedup, keep item order then new wait refs.
        current = json.loads(tail.read_bytes())
        current["smoke_refs"] = [R2, R3]
        tail.write_bytes(json.dumps(current, sort_keys=True).encode() + b"\n")
        item = json.loads(tail.read_bytes())
        plan, = self.cli()["planned"]
        self.assertEqual(plan["at"], AT)
        self.assertIn("+09:00", plan["at"])
        self.assertEqual(plan["smoke_refs"], [R1, R2])
        self.assertEqual(self.cli("--apply")["migrated"], 1)
        migrated = json.loads(tail.read_bytes())
        self.assertIsNone(migrated["wait"])
        self.assertEqual(migrated["smoke_refs"], [R2, R3, R1])
        message = self.project.kernel_queues._message_by_id(plan["id"])
        self.assertEqual(message["deliver_at"], AT)
        self.assertEqual(message["body"], {"text": plan["text"]})

    def test_empty_wait_refs_keep_absent_item_field(self):
        tail, item = self.deadline("doing", smoke_refs=[])
        plan, = self.cli()["planned"]
        self.assertEqual(plan["smoke_refs"], [])
        self.assertEqual(self.cli("--apply")["migrated"], 1)
        migrated = json.loads(tail.read_bytes())
        self.assertIsNone(migrated["wait"])
        self.assertNotIn("smoke_refs", migrated)

    def test_malformed_wait_smoke_refs_fail_closed(self):
        from mizu.errors import Denied
        R1 = "a" * 32
        tail, item = self.deadline("doing")
        base = dict(item)
        bad_waits = [
            {"kind": "deadline", "at": AT, "smoke_refs": R1},
            {"kind": "deadline", "at": AT, "smoke_refs": ["xyz"]},
            {"kind": "deadline", "at": AT, "smoke_refs": [R1, R1]},
            {"kind": "deadline", "at": AT, "smoke_refs": [None]},
            {"kind": "deadline", "at": AT, "smoke_refs": ["A" * 32]},
            {"kind": "deadline", "at": AT, "smoke_refs": ["a" * 31]},
            {"kind": "deadline", "at": AT, "smoke_refs": [R1], "extra": 1},
            {"kind": "deadline", "smoke_refs": [R1]},
            {"kind": "deadline", "at": "not-a-time", "smoke_refs": [R1]},
            {"kind": "deadline", "at": "2026-01-02T00:00:00", "smoke_refs": [R1]},
        ]
        for i, wait in enumerate(bad_waits):
            with self.subTest(i=i):
                with self.assertRaises(Denied):
                    mig.reminder(self.project, dict(base, wait=wait))
        # Malformed stored history also fails closed end to end without clearing.
        bad = dict(base, wait={"kind": "deadline", "at": AT, "smoke_refs": ["xyz"]})
        tail.write_bytes(json.dumps(bad, sort_keys=True).encode() + b"\n")
        self.cli(fails=True)
        self.cli("--apply", fails=True)
        self.assertEqual(json.loads(tail.read_bytes()), bad)

    def test_merged_overflow_fails_closed(self):
        full = ["%032x" % i for i in range(64)]
        extra = "%032x" % 64
        self.assertNotIn(extra, full)
        tail, item = self.deadline("doing", smoke_refs=[extra])
        current = json.loads(tail.read_bytes())
        current["smoke_refs"] = full
        tail.write_bytes(json.dumps(current, sort_keys=True).encode() + b"\n")
        item = json.loads(tail.read_bytes())
        # Preview validates the merged union before any side effect.
        self.cli(fails=True)
        self.cli("--apply", fails=True)
        self.assertEqual(json.loads(tail.read_bytes()), item)
        self.assertEqual(self.project.kernel_queues._message_by_id("0" * 32), None)
        # Recovery: drop the retired pin from the wait, then the rerun succeeds.
        item["wait"] = {"kind": "deadline", "at": AT}
        tail.write_bytes(json.dumps(item, sort_keys=True).encode() + b"\n")
        self.assertEqual(self.cli("--apply")["migrated"], 1)
        self.assertEqual(json.loads(tail.read_bytes())["smoke_refs"], full)

    def test_max_inert_wait_with_full_refs_fits_bound(self):
        import sys as _sys
        _sys.path.insert(0, str(DEVELOPMENT.parents[1] / "src"))
        from mizu.fs import canonical as _canonical
        from mizu_development.waits import MAX_INERT_WAIT_BYTES
        refs = ["%032x" % i for i in range(64)]
        wait = {"kind": "deadline", "at": AT, "smoke_refs": refs}
        self.assertLessEqual(len(_canonical(wait)), MAX_INERT_WAIT_BYTES)
        tail, item = self.deadline("doing", smoke_refs=refs)
        self.assertEqual(self.cli("--apply")["migrated"], 1)
        self.assertEqual(json.loads(tail.read_bytes())["smoke_refs"], refs)

    def test_illegal_deadline_fields(self):
        tail, item = self.deadline("doing", unexpected=1)
        self.cli("--apply", fails=True)
        self.assertEqual(json.loads(tail.read_bytes()), item)

    def test_history_refuses_pending_deadline_before_writes(self):
        tail, item = self.deadline("blocked")
        for args in ((), ("--apply",)):
            self.assertIn("migrate_reminders.py", self.history_cli(*args, fails=True))
        self.assertFalse((self.project.root / "queues/work_history").exists())
        self.assertFalse((self.project.root / "work-items.archive").exists())
        self.assertEqual(json.loads(tail.read_bytes()), item)

    def test_reminder_requires_a_working_handoff(self):
        from mizu import queue_facts
        tail, item = self.deadline("doing")
        plan, = self.cli()["planned"]
        self.file.write_text(self.base + self.queue + '\n[roles.worker.context_sections]\nexclude = ["queues"]\n')
        for args in ((), ("--apply",)):
            self.assertIn("Cannot wake", self.cli(*args, fails=True))
        self.assertIsNone(self.project.kernel_queues._message_by_id(plan["id"]))
        self.assertEqual(json.loads(tail.read_bytes()), item)
        self.file.write_text(self.base + self.queue)
        self.assertEqual(self.cli("--apply")["migrated"], 1)
        self.assertTrue(self.history_cli("--apply")["verified"])
        self.assertTrue(queue_facts.due(self.project, "worker"))

    def test_historical_deadline_does_not_block_history(self):
        store = self.project.work_items
        created = store.create(idempotency_key="historical", title="historical", actor="worker")
        key = created["record"]["work_item"]["id"]
        store.transition(key, expected_rev=1, status="doing", actor="worker")
        store.transition(key, expected_rev=2, status="blocked", actor="worker")
        self.export_legacy()
        # A superseded deadline on a historical revision is inert history:
        # only the current tail (here: no wait) gates cutover.
        middle = self.project.root / "work-items" / key / hist.NAMES[2]
        record = json.loads(middle.read_bytes())
        record["wait"] = {"kind": "deadline", "at": AT}
        middle.write_bytes(json.dumps(record, sort_keys=True).encode() + b"\n")
        self.assertEqual(self.cli()["planned"], [])
        self.assertEqual(self.history_cli()["records"], 3)
        self.assertTrue(self.history_cli("--apply")["verified"])

        self.assertEqual(store._history_record(key, 2)["wait"], record["wait"])


if __name__ == "__main__":
    unittest.main()
