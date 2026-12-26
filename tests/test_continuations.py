"""Internal continuation protocol; local fake drivers, no provider/sandbox calls."""
import contextlib
import dataclasses
import json
import shutil
import threading
import uuid
from unittest.mock import patch

from support import Fixture, ScriptDriver
from mizu import pending_units as c, engine_admission, snapshot as snapshot_module, storage_runs
from mizu.pending_units import MAX_PENDING, PendingUnits, identity, ready, successor
from mizu.admission import _Queue, role_exclusion
from mizu.errors import Busy, Denied, InfraExceeded, LimitExceeded, SnapshotConflict
from mizu.fs import lock, now, publish_pointer, read_json, write_json
from mizu.project import Project
from mizu.runtime import Engine
from mizu.storage import audit


class ContinuationFixture(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.snapshots
        self.engine = Engine(self.config, driver=ScriptDriver(lambda *_: self.fail("No model calls")))

    @contextlib.contextmanager
    def admitted(self, engine, project, *, expected=None, wait=False):
        role = engine.config.roles["worker"]
        intent = engine._begin_run(project, role, "worker")
        with contextlib.ExitStack() as stack:
            row, _, _, _ = engine._admit_run(project, "worker", role, stack, stack,
                expected or intent, retry_busy=wait, enqueue_busy=False,
                record_admission=None, bind_admission=None)
            yield row

    def seal(self, outcome="continue", role="worker", *, next_step=None):
        source = uuid.uuid4().hex
        current = self.store.get()
        write_json(self.project.root / "runs" / source / "started.json", {
            "run": source, "role": role, "snapshot": current["id"],
            "started_at": "2020-01-01T00:00:00+00:00"})
        snapshot = self.store.create(self.store.capture_files(self.project.workspace),
            goal=current["goal"], state="state", run=source, outcome=outcome,
            summary="yield", author=role, parent=current["id"],
            next_step=next_step)
        self.prepare(snapshot)
        return source, snapshot

    def prepare(self, snapshot, parent=None):
        finish = {k: snapshot[k] for k in ("outcome", "summary", "state", "finish_effects", "next_step")
                  if k in snapshot}
        result = {"run": snapshot["run"], "role": snapshot["author"], "status": "prepared",
                  "finished_at": now(), "snapshot": snapshot["id"], "finish": finish}
        if parent:
            result["continuation"] = identity(parent)
        write_json(self.store.root / "runs" / snapshot["run"] / "result.json", result)

    def publish_yield(self, source, snapshot, role="worker"):
        self.store.publish(snapshot, yielded_by=(role, source))
        return ready(self.store, role)

    def committed(self, *, next_step=None):
        source, snapshot = self.seal(next_step=next_step)
        row = self.publish_yield(source, snapshot)
        return row, snapshot


class ContinuationTests(ContinuationFixture):

    def test_unpublished_or_plain_published_seal_cannot_be_scheduled(self):
        source, snapshot = self.seal()
        self.assertIsNone(ready(self.store, "worker"))
        self.store.publish(snapshot)
        self.assertNotIn("continuations", read_json(self.store.root / "current.json"))
        # Already-current publication is always a no-op, even with yielded_by.
        self.store.publish(snapshot, yielded_by=("worker", source))
        self.assertNotIn("continuations", read_json(self.store.root / "current.json"))
        self.assertIsNone(ready(self.store, "worker"))
        self.assertEqual(PendingUnits(snapshot_module.pointer_at(self.store.root)).rows, [])
        # Advancing the head also prevents retroactive scheduling.
        _, later = self.seal(outcome="wait")
        self.store.publish(later)
        with self.assertRaises(SnapshotConflict):
            self.store.publish(snapshot, yielded_by=("worker", source))
        self.assertIsNone(ready(self.store, "worker"))

    def test_publication_failure_before_pointer_commit_leaves_no_intent(self):
        source, snapshot = self.seal()
        old = read_json(self.store.root / "current.json")
        with patch.object(snapshot_module, "publish_pointer", side_effect=OSError("crash before commit")):
            with self.assertRaises(OSError):
                self.store.publish(snapshot, yielded_by=("worker", source))
        self.assertGreater(len(list((self.store.root / "histories").iterdir())), 1)
        self.assertEqual(read_json(self.store.root / "current.json"), old)
        restarted = Project(self.config, self.project.name)
        self.assertIsNone(ready(restarted.snapshots, "worker"))
        with self.admitted(Engine(self.config), restarted) as reserved:
            self.assertIsNone(reserved)
        self.store.publish(snapshot, yielded_by=("worker", source))
        row = ready(self.store, "worker")
        self.assertEqual((row["source_run"], row["snapshot"]),
                         (source, snapshot["id"]))
        self.assertEqual(row["successor"], successor("worker", source, snapshot["id"]))

    def test_publication_failure_after_pointer_commit_recovers_exact_seal(self):
        source, snapshot = self.seal()
        expected = successor("worker", source, snapshot["id"])
        def commit_then_crash(*args, **kwargs):
            publish_pointer(*args, **kwargs)
            raise OSError("publisher died before observing success")
        with patch.object(snapshot_module, "publish_pointer", side_effect=commit_then_crash):
            with self.assertRaises(OSError):
                self.store.publish(snapshot, yielded_by=("worker", source))
        restarted = Project(self.config, self.project.name)
        self.assertEqual(restarted.snapshots.get()["id"], snapshot["id"])
        row = ready(restarted.snapshots, "worker")
        self.assertEqual((row["successor"], row["snapshot"]),
                         (expected, snapshot["id"]))
        with self.admitted(Engine(self.config), restarted) as reserved:
            self.assertEqual(identity(reserved), identity(row))
            self.assertEqual(reserved["current_snapshot"], snapshot["id"])
        self.assertEqual(ready(restarted.snapshots, "worker"), row)

    def test_later_publications_preserve_proof_beyond_history_window(self):
        original, snapshot = self.committed()
        with self.admitted(self.engine, self.project) as earlier:
            self.assertEqual(earlier["current_snapshot"], snapshot["id"])
        self.store.history_index = 1
        for _ in range(3):
            _, later = self.seal(outcome="wait")
            self.store.publish(later)
        self.assertNotIn(snapshot["id"], self.store._history_ids())
        self.assertEqual(ready(self.store, "worker")["snapshot"], snapshot["id"])
        with self.admitted(self.engine, self.project) as reserved:
            self.assertEqual(reserved["successor"], original["successor"])
            self.assertEqual(reserved["current_snapshot"], later["id"])
            # Same root and code, but the old admission no longer names the head.
            with self.assertRaises(Denied):
                engine_admission.start_unit(self.store, earlier, {
                    "run": earlier["successor"], "role": "worker",
                    "snapshot": earlier["current_snapshot"], "started_at": now()})
        self.assertEqual(audit(self.project)["snapshots"]["live"], 2)

    def test_cas_loser_never_commits_intent(self):
        source, snapshot = self.seal()
        _, winner = self.seal(outcome="wait")
        self.store.publish(winner)
        with self.assertRaises(SnapshotConflict):
            self.store.publish(snapshot, yielded_by=("worker", source))
        self.assertIsNone(ready(self.store, "worker"))
        self.assertEqual(PendingUnits(snapshot_module.pointer_at(self.store.root)).rows, [])
        with self.admitted(self.engine, self.project) as reserved:
            self.assertIsNone(reserved)

    def test_continuation_requires_declared_role_effect(self):
        role = dataclasses.replace(self.config.roles["worker"], finish_outcomes=("again", "pause"),
                                   outcome_effects={"continuation": ("again", "hidden")})
        self.store.config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": role})
        for name in ("continue", "pause", "hidden"):
            with self.subTest(name=name), self.assertRaises(Denied):
                self.publish_yield(*self.seal(name))
        source, snapshot = self.seal("again")
        self.publish_yield(source, snapshot)
        self.assertEqual(ready(self.store, "worker")["source_run"], source)
        # The admitted writer no longer offers "again". Its already
        # committed obligation survives the change in selectable outcomes.
        self.store.config = self.config
        with self.admitted(self.engine, self.project) as bound:
            self.assertEqual(bound["source_run"], source)
            self.assertIsNone(bound["next_step"])

    def test_publication_requires_enabled_writer_and_declared_outcome(self):
        source, snapshot = self.seal()
        expected = successor("worker", source, snapshot["id"])
        roles = dict(self.config.roles)
        worker = roles.pop("worker")
        for current in (roles, dict(roles, worker=dataclasses.replace(worker, workspace="read")),
                        dict(roles, worker=dataclasses.replace(worker, finish_outcomes=("wait",)))):
            self.store.config = dataclasses.replace(self.config, roles=current)
            with self.assertRaises(Denied):
                self.store.publish(snapshot, yielded_by=("worker", source))
        self.store.config = dataclasses.replace(self.config, roles={**roles, "worker": worker})
        self.store.publish(snapshot, yielded_by=("worker", source))
        self.assertEqual(ready(self.store, "worker")["successor"], expected)

    def test_non_continue_seals_cannot_publish_continuation(self):
        for outcome in ("done", "wait", "blocked", "bounded", "cancel", "final"):
            with self.subTest(outcome=outcome):
                source, snapshot = self.seal(outcome)
                with self.assertRaises(Denied):
                    self.publish_yield(source, snapshot)
        self.assertIsNone(ready(self.store, "worker"))

    def test_source_identity_and_input_are_checked(self):
        source, snapshot = self.seal()
        with self.assertRaises(Denied):
            self.store.publish(snapshot, yielded_by=("worker", uuid.uuid4().hex))
        started = self.store.root / "runs" / source / "started.json"
        original = read_json(started)
        for change in ({"role": "reporter"}, {"snapshot": snapshot["id"]},
                       {"started_at": "invalid"}, {"started_at": "2020-01-01T00:00:00.1234567+00:00"}):
            write_json(started, {**original, **change})
            with self.subTest(change=change), self.assertRaises(Denied):
                self.publish_yield(source, snapshot)
        other_source, other_snapshot = self.seal(role="reviewer")
        write_json(self.store.root / "runs" / other_source / "started.json", {
            "run": other_source, "role": "worker", "snapshot": other_snapshot["parent"], "started_at": now()})
        with self.assertRaises(Denied):
            self.publish_yield(other_source, other_snapshot)
        self.assertIsNone(ready(self.store, "worker"))
        self.assertEqual(PendingUnits(snapshot_module.pointer_at(self.store.root)).rows, [])

    def test_only_prepared_source_can_publish_continuation(self):
        source, snapshot = self.seal()
        directory = self.store.root / "runs" / source
        write_json(directory / "error.json", {
            "run": source, "role": "worker", "status": "interrupted",
            "error": "failed before result write", "finished_at": now()})
        with self.assertRaises(Denied):
            self.publish_yield(source, snapshot)
        (directory / "error.json").unlink()
        (directory / "result.json").unlink()
        with self.assertRaises(Denied):
            self.publish_yield(source, snapshot)
        write_json(directory / "result.json", {
            "run": source, "role": "worker", "status": "completed",
            "finished_at": now()})
        with self.assertRaises(Denied):
            self.publish_yield(source, snapshot)
        self.assertIsNone(ready(self.store, "worker"))
        self.assertEqual(PendingUnits(snapshot_module.pointer_at(self.store.root)).rows, [])

    def test_duplicate_reservations_and_restart_have_one_logical_identity(self):
        original, snapshot = self.committed()
        for _ in range(3):
            restarted = Project(self.config, self.project.name)
            with self.admitted(Engine(self.config), restarted) as reserved:
                self.assertEqual(reserved["successor"], original["successor"])
                self.assertEqual(reserved["snapshot"], snapshot["id"])
        rows = PendingUnits(snapshot_module.pointer_at(self.store.root)).rows
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0], original)
        # Reservation alone is not a run; only Engine accepts the identity.
        self.assertFalse((self.store.root / "runs" / original["successor"]).exists())

    def test_racing_wake_cannot_hold_same_writer_or_change_identity(self):
        original, _ = self.committed()
        errors = []
        def competing_wake():
            try:
                with self.admitted(Engine(self.config), self.project):
                    errors.append("unexpected admission")
            except Busy:
                errors.append("busy")
        with self.admitted(self.engine, self.project) as reserved:
            thread = threading.Thread(target=competing_wake)
            thread.start()
            thread.join(60)
            self.assertFalse(thread.is_alive())
            self.assertEqual(errors, ["busy"])
            self.assertEqual(reserved["successor"], original["successor"])
        with self.admitted(self.engine, self.project) as reserved:
            self.assertEqual(reserved["successor"], original["successor"])

    def test_stop_authority_budget_and_drain_holds_preserve_intent(self):
        self.committed()
        original = ready(self.store, "worker")
        self.engine.stop.set()
        with self.assertRaises(Busy), self.admitted(self.engine, self.project):
            pass
        self.engine.stop.clear()
        for control in ({"armed": False}, {"paused": True}, {"draining": True}):
            with self.subTest(control=control):
                self.project.set_control(**control)
                with self.assertRaises((Denied, Busy)), self.admitted(self.engine, self.project):
                    pass
                self.project.set_control(armed=True, paused=False, draining=False)
        limited = dataclasses.replace(self.config, limits=dataclasses.replace(self.config.limits, daily_requests=0))
        with self.assertRaises(InfraExceeded), self.admitted(Engine(limited), self.project):
            pass
        self.assertEqual(ready(self.store, "worker"), original)

    def test_authority_is_rechecked_at_admission(self):
        self.committed()
        original = ready(self.store, "worker")
        admit = self.engine._admit
        def revoke(*args, **kwargs):
            self.project.set_control(paused=True)
            return admit(*args, **kwargs)
        with patch.object(self.engine, "_admit", side_effect=revoke):
            with self.assertRaises(Denied), self.admitted(self.engine, self.project):
                pass
        self.assertEqual(ready(self.store, "worker"), original)

    def test_retention_pins_source_and_any_existing_successor(self):
        original, _ = self.committed()
        for run in (original["source_run"], original["successor"]):
            directory = self.store.root / "runs" / run
            write_json(directory / "started.json", {
                "run": run, "role": "worker", "snapshot": "a" * 64,
                "started_at": "2020-01-01T00:00:00+00:00"})
            write_json(directory / "result.json", {
                "run": run, "role": "worker", "snapshot": "a" * 64,
                "finished_at": "2020-01-01T00:00:01+00:00", "status": "completed",
                "finish": {"outcome": "continue", "state": "", "summary": "old"}})
        planned = storage_runs.plan(self.project)
        self.assertTrue(planned["complete"], planned)
        self.assertEqual(planned["pinned_runs"], 2)
        self.assertEqual(planned["runs"], [])
        pointer = snapshot_module.pointer_at(self.store.root)
        pointer.pop("continuations")
        write_json(self.store.root / "current.json", pointer)
        unpinned = storage_runs.plan(self.project)
        self.assertTrue(unpinned["complete"], unpinned)
        self.assertEqual(set(unpinned["runs"]),
                         {original["source_run"], original["successor"]})

    def test_malformed_registry_fails_publication_reservation_and_retention_closed(self):
        self.committed()
        _, later = self.seal()
        pointer = snapshot_module.pointer_at(self.store.root)
        pointer["continuations"]["entries"][0]["state"] = "surprise"
        write_json(self.store.root / "current.json", pointer)
        with self.assertRaises(Denied):
            self.store.publish(later)
        with self.assertRaises(Denied), self.admitted(self.engine, self.project):
            pass
        self.assertFalse(storage_runs.plan(self.project)["complete"])
        self.assertGreater(audit(self.project)["reference_records_skipped"], 0)

    def test_registry_bounds_duplicates_and_oversized_pointer(self):
        original, _ = self.committed()
        pointer = snapshot_module.pointer_at(self.store.root)
        for value in (None, {"version": True, "entries": []},
                      {"version": 2, "entries": [original] * 2},
                      {"version": 2, "entries": [original] * (MAX_PENDING + 1)}):
            with self.subTest(value=type(value).__name__):
                with self.assertRaises(Denied):
                    PendingUnits({"continuations": value})
        path = self.store.root / "current.json"
        path.write_bytes(b" " * (snapshot_module.POINTER_BYTES + 1))
        with self.assertRaises(LimitExceeded):
            ready(self.store, "worker")
        write_json(path, pointer)

    def test_waiting_reservation_joins_fifo_tail(self):
        self.committed()
        config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, parallel_runs=1, admission_queue_capacity=2))
        engine = Engine(config)
        attempt = _Queue.attempt
        observed = []
        with contextlib.closing(_Queue(config, [role_exclusion(self.project.root, "reporter")])) as older:
            with lock(config.data / "slots/0.lock"):
                with self.assertRaises(Busy):
                    older.attempt(enqueue=True)
            def ordered_attempt(candidate, **kwargs):
                try:
                    return attempt(candidate, **kwargs)
                except Busy:
                    if candidate is not older and not observed:
                        tickets = read_json(config.data / "slots/queue.json")["tickets"]
                        observed.append([t["id"] for t in tickets])
                        self.assertEqual(observed[0], [older.identity, candidate.identity])
                        with attempt(older, enqueue=True):
                            pass
                    raise
            # Deterministically service older demand at the first refusal;
            # no sleeps, wall-clock races, child processes, or paid calls.
            with patch.object(_Queue, "attempt", ordered_attempt), \
                    patch.object(engine.stop, "wait", return_value=False):
                with self.admitted(engine, self.project, wait=True) as reserved:
                    self.assertIsNotNone(reserved)
        self.assertEqual(len(observed), 1)
        self.assertEqual(read_json(config.data / "slots/queue.json")["tickets"], [])

    def test_authority_revoked_after_slot_grant_does_not_reserve(self):
        self.committed()
        original = ready(self.store, "worker")
        check = self.engine._check_admission
        calls = []
        def recheck(project):
            calls.append(True)
            if len(calls) == 3:  # outer, queue attempt, successful slot grant
                project.set_control(paused=True)
            return check(project)
        with patch.object(self.engine, "_check_admission", side_effect=recheck):
            with self.assertRaises(Denied), self.admitted(self.engine, self.project):
                pass
        self.assertEqual(len(calls), 3)
        self.assertEqual(ready(self.store, "worker"), original)
        # Refusal releases the execution exclusions, it doesn't lend them.
        with lock(role_exclusion(self.project.root, "worker"), blocking=False), \
                lock(self.project.root / "locks/workspace.lock", blocking=False):
            pass

    def test_full_registry_and_per_role_conflict_defer_without_overwrite(self):
        source, snapshot = self.seal()
        original = self.publish_yield(source, snapshot)
        other_source, other_snapshot = self.seal()
        with self.assertRaisesRegex(Busy, "pending continuation"):
            self.publish_yield(other_source, other_snapshot)
        self.assertEqual(ready(self.store, "worker"), original)
        rows = []
        for index in range(MAX_PENDING):
            role, run, sid = f"writer-{index}", f"{index:032x}", f"{index:064x}"
            rows.append({"role": role, "source_run": run, "snapshot": sid,
                         "successor": successor(role, run, sid)})
        pointer = snapshot_module.pointer_at(self.store.root)
        pointer["continuations"] = {"version": 2, "entries": rows}
        self.assertEqual(len(PendingUnits(pointer).sources), MAX_PENDING)
        write_json(self.store.root / "current.json", pointer)
        self.assertLess((self.store.root / "current.json").stat().st_size, snapshot_module.POINTER_BYTES)
        with self.assertRaisesRegex(Busy, "registry is full"):
            self.publish_yield(other_source, other_snapshot)
        self.assertEqual(PendingUnits(snapshot_module.pointer_at(self.store.root)).rows, rows)

    def test_pinned_source_evidence_missing_fails_retention_closed(self):
        original, _ = self.committed()
        shutil.rmtree(self.store.root / "runs" / original["source_run"])
        self.assertFalse(storage_runs.plan(self.project)["complete"])

    def test_missing_committed_manifest_cannot_reserve(self):
        _, snapshot = self.committed()
        # Advance the head so the source is not also the current manifest.
        _, later = self.seal(outcome="wait")
        self.store.publish(later)
        original = ready(self.store, "worker")
        (self.store.root / "snapshots" / (snapshot["id"] + ".json")).unlink()
        with self.assertRaises(Denied), self.admitted(self.engine, self.project):
            pass
        self.assertEqual(ready(self.store, "worker"), original)


class EngineContinuationTests(ContinuationFixture):
    """Real Engine/queue with a local ScriptDriver, never provider replay."""
    def seeded_start(self):
        original, snapshot = self.committed()
        with self.admitted(self.engine, self.project) as row:
            engine_admission.start_unit(self.store, row, {"run": row["successor"], "role": "worker",
                                    "snapshot": snapshot["id"], "started_at": now()})
        return original, snapshot, self.store.root / "runs" / original["successor"]

    def test_engine_accepts_current_tree_and_identity_once(self):
        original, _ = self.committed(next_step="Inspect the updated files")
        (self.project.workspace / "app.py").write_bytes(b"VALUE = 3\n")
        _, later = self.seal(outcome="wait")
        self.store.publish(later)
        def work(ctx, prompt, _):
            opening = json.loads(prompt)
            self.assertEqual(opening["continuation_step"], "Inspect the updated files")
            self.assertEqual(opening["continuation_source_snapshot"], original["snapshot"])
            self.assertEqual(ctx.run_dir.name, original["successor"])
            self.assertEqual(ctx.snapshot["id"], later["id"])
            self.assertEqual((ctx.workspace / "app.py").read_bytes(), b"VALUE = 3\n")
            started = read_json(ctx.run_dir / "started.json")
            self.assertEqual(started["continuation"], identity(original))
            self.assertEqual(started["snapshot"], later["id"])
            self.assertRegex(ctx._admission_id, r"^[0-9a-f]{32}$")
            dispatch = read_json(ctx.run_dir / "dispatch-attempts.json")["attempts"][0]
            self.assertEqual(dispatch["admission_id"], ctx._admission_id)
            self.assertEqual(read_json(self.project.root / "active/worker.json")["run"], ctx.run_dir.name)
            self.assertEqual(ready(self.store, "worker"), original)
        driver = ScriptDriver(work)
        result = Engine(self.config, driver=driver).run(self.project, "worker", event_trigger=True)
        self.assertEqual(result["run"], original["successor"])
        self.assertEqual(result["status"], "completed")
        self.assertEqual(len(driver.calls), 1)
        self.assertIsNone(ready(self.store, "worker"))
        self.assertEqual(Engine(self.config, driver=driver).run(
            self.project, "worker", event_trigger=True)["skipped"], "no-event")
        self.assertEqual(len(driver.calls), 1)

    def test_engine_fifo_refusals_leave_committed_intent(self):
        original, _ = self.committed()
        config = dataclasses.replace(self.config, limits=dataclasses.replace(
            self.config.limits, parallel_runs=1, admission_queue_capacity=1))
        engine = Engine(config, driver=self.engine.driver)
        with contextlib.closing(_Queue(config, [role_exclusion(self.project.root, "reporter")])) as older:
            with lock(config.data / "slots/0.lock"):
                with self.assertRaises(Busy):
                    older.attempt(enqueue=True)
                with self.assertRaisesRegex(Busy, "queue is full"):
                    engine.run(self.project, "worker", retry_busy=True)
            with self.assertRaisesRegex(Busy, "Older execution admission is ready"):
                engine.run(self.project, "worker")
            self.assertEqual(ready(self.store, "worker"), original)
            with older.attempt(enqueue=True):
                with self.assertRaises(Busy):
                    engine.run(self.project, "worker")
        driver = ScriptDriver()
        result = Engine(config, driver=driver).run(self.project, "worker")
        self.assertEqual(result["run"], original["successor"])
        self.assertEqual(len(driver.calls), 1)

    def test_duplicate_wake_after_another_consumer_settled_is_stale(self):
        original, _ = self.committed()
        driver = ScriptDriver()
        engine = Engine(self.config, driver=driver)
        admit = engine._admit_run
        def raced(*args, **kwargs):
            with patch.object(engine, "_admit_run", admit):
                first = engine.run(self.project, "worker")
                self.assertEqual(first["run"], original["successor"])
            return admit(*args, **kwargs)
        with patch.object(engine, "_admit_run", raced):
            self.assertEqual(engine.run(self.project, "worker")["skipped"], "stale-continuation")
        self.assertEqual(len(driver.calls), 1)

    def test_crash_before_durable_start_retries_same_empty_directory(self):
        original, _ = self.committed()
        directory = self.store.root / "runs" / original["successor"]
        directory.mkdir()
        (directory / ".new-abandoned").write_bytes(b"uncommitted start bytes")
        with patch.object(engine_admission, "start_unit", side_effect=OSError("crash before start")):
            with self.assertRaisesRegex(OSError, "crash before start"):
                self.engine.run(self.project, "worker")
        self.assertEqual(ready(self.store, "worker")["successor"], original["successor"])
        self.assertFalse((directory / "started.json").exists())
        driver = ScriptDriver()
        self.assertEqual(Engine(self.config, driver=driver).run(
            self.project, "worker")["run"], original["successor"])
        self.assertEqual(len(driver.calls), 1)
        self.assertEqual((directory / ".new-abandoned").read_bytes(), b"uncommitted start bytes")

    def test_crash_after_started_before_active_pointer_never_dispatches(self):
        from mizu import runtime
        original, _ = self.committed()
        write = runtime.write_json
        def crash(path, value, **kwargs):
            if path == self.project.root / "active/worker.json":
                raise OSError("crash before active pointer")
            return write(path, value, **kwargs)
        with patch.object(runtime, "write_json", side_effect=crash):
            with self.assertRaisesRegex(OSError, "crash before active pointer"):
                self.engine.run(self.project, "worker")
        started = read_json(self.store.root / "runs" / original["successor"] / "started.json")
        self.assertEqual(started["continuation"], identity(original))
        restarted = Project(self.config, self.project.name)
        result = Engine(self.config, driver=self.engine.driver).run(restarted, "worker")
        self.assertEqual(result["run"], original["successor"])
        self.assertEqual(result["status"], "interrupted")
        self.assertIsNone(ready(self.store, "worker"))
        self.assertEqual(self.engine.driver.calls, [])

    def test_start_write_succeeds_but_caller_sees_failure(self):
        original, _ = self.committed()
        start = engine_admission.start_unit
        def crash(*args):
            start(*args)
            raise OSError("unobserved durable start")
        with patch.object(engine_admission, "start_unit", side_effect=crash):
            with self.assertRaises(OSError):
                self.engine.run(self.project, "worker")
        self.assertEqual(self.engine.run(self.project, "worker")["status"], "interrupted")
        self.assertEqual(self.engine.driver.calls, [])

    def test_existing_terminal_result_is_returned_byte_for_byte(self):
        original, snapshot, directory = self.seeded_start()
        output = self.store.create(self.store.capture_files(self.project.workspace),
            goal=self.store.get(snapshot["id"])["goal"], state="state",
            run=original["successor"], outcome="wait", summary="already finished",
            author="worker", parent=snapshot["id"])
        self.store.publish(output)
        result = {"run": original["successor"], "role": "worker", "status": "completed",
                  "snapshot": output["id"], "finished_at": now(),
                  "finish": {"outcome": "wait", "summary": "already finished", "state": "state",
                             "finish_effects": output["finish_effects"]}}
        write_json(directory / "result.json", result)
        with self.assertRaises(Denied):
            self.engine.run(self.project, "worker")
        self.assertEqual(ready(self.store, "worker"), original)
        result["continuation"] = identity(original)
        write_json(directory / "result.json", result)
        before = (directory / "started.json").read_bytes(), (directory / "result.json").read_bytes()
        write_json(self.project.root / "active/worker.json", {"run": original["successor"]})
        _, later = self.seal(outcome="wait")
        self.store.publish(later)
        self.assertEqual(self.engine.run(self.project, "worker"), result)
        self.assertEqual(before, ((directory / "started.json").read_bytes(), (directory / "result.json").read_bytes()))
        self.assertFalse((self.project.root / "active/worker.json").exists())
        self.assertIsNone(ready(self.store, "worker"))
        self.assertTrue(c.settle(self.store, original))
        self.assertEqual(self.engine.driver.calls, [])

    def test_corrupt_terminal_records_are_not_consumed_or_rewritten(self):
        original, snapshot, directory = self.seeded_start()
        output = self.store.create(self.store.capture_files(self.project.workspace),
            goal=snapshot["goal"], state="state", run=original["successor"],
            outcome="wait", summary="already finished", author="worker", parent=snapshot["id"])
        self.store.publish(output)
        result = {"run": original["successor"], "role": "worker", "status": "completed",
                  "snapshot": output["id"], "finished_at": now(),
                  "finish": {"outcome": "wait", "summary": "already finished", "state": "state",
                             "finish_effects": output["finish_effects"]}}
        _, later = self.seal(outcome="wait")
        self.store.publish(later)
        active = self.project.root / "active/worker.json"
        write_json(active, {"run": original["successor"]})
        pointer = snapshot_module.pointer_at(self.store.root)
        for name in ("result.json", "error.json"):
            for raw in (b"null", b"[]", b'"text"', b"1", b"true", b"{"):
                with self.subTest(name=name, raw=raw):
                    for terminal in ("result.json", "error.json"):
                        (directory / terminal).unlink(missing_ok=True)
                    if name == "error.json":
                        write_json(directory / "result.json", result)
                    (directory / name).write_bytes(raw)
                    before = {p.name: p.read_bytes() for p in directory.iterdir()}
                    with self.assertRaises(Denied):
                        self.engine.run(self.project, "worker")
                    self.assertEqual({p.name: p.read_bytes() for p in directory.iterdir()}, before)
                    self.assertEqual(snapshot_module.pointer_at(self.store.root), pointer)
                    self.assertEqual(ready(self.store, "worker")["successor"], original["successor"])
                    self.assertEqual(read_json(active), {"run": original["successor"]})
        self.assertEqual(self.engine.driver.calls, [])

    def test_recovery_refuses_changed_terminal_records_before_writing(self):
        original, _, directory = self.seeded_start()
        terminal = c.writer_terminal
        for name in ("result.json", "error.json", "child.json"):
            with self.subTest(name=name):
                path = directory / name
                def corrupt_after_read(*args):
                    result = terminal(*args)
                    path.write_bytes(b"{}")
                    return result
                with patch.object(c, "writer_terminal", side_effect=corrupt_after_read):
                    with self.assertRaises(Denied):
                        self.engine.run(self.project, "worker")
                self.assertEqual(path.read_bytes(), b"{}")
                other = "error.json" if name == "result.json" else "result.json"
                self.assertFalse((directory / other).exists())
                self.assertEqual(ready(self.store, "worker")["successor"], original["successor"])
                path.unlink()
        self.assertEqual(self.engine.driver.calls, [])

    def test_valid_error_only_and_paired_terminal_records_are_preserved(self):
        for paired in (False, True):
            with self.subTest(paired=paired):
                original, snapshot, directory = self.seeded_start()
                error = {"run": original["successor"], "role": "worker", "status": "interrupted",
                         "finished_at": now(), "error": "execution interrupted",
                         "durability": "confirmed", "continuation": identity(original)}
                result = {**error, "snapshot": snapshot["id"]}
                write_json(directory / "error.json", error)
                if paired:
                    write_json(directory / "result.json", result)
                before = {p.name: p.read_bytes() for p in directory.iterdir()}
                self.assertEqual(self.engine.run(self.project, "worker"), result)
                for name, raw in before.items():
                    self.assertEqual((directory / name).read_bytes(), raw)
                self.assertIsNone(ready(self.store, "worker"))
        self.assertEqual(self.engine.driver.calls, [])

    def test_matching_run_terminal_with_wrong_snapshot_is_not_consumed(self):
        original, snapshot, directory = self.seeded_start()
        forged = {"run": original["successor"], "role": "worker", "status": "completed",
                  "continuation": identity(original),
                  "snapshot": snapshot["id"], "finished_at": now(),
                  "finish": {"outcome": "continue", "summary": "not this run", "state": "state"}}
        write_json(directory / "result.json", forged)
        before = (directory / "result.json").read_bytes()
        with self.assertRaisesRegex(Denied, "output snapshot is missing"):
            self.engine.run(self.project, "worker")
        self.assertEqual((directory / "result.json").read_bytes(), before)
        self.assertIsNotNone(ready(self.store, "worker"))
        self.assertEqual(self.engine.driver.calls, [])

    def test_prepared_result_is_interrupted_not_republished(self):
        original, snapshot, directory = self.seeded_start()
        output = self.store.create(self.store.capture_files(self.project.workspace),
            goal=self.store.get(snapshot["id"])["goal"], state="state",
            run=original["successor"], outcome="continue", summary="prepared",
            author="worker", parent=snapshot["id"])
        prepared = {"run": original["successor"], "role": "worker", "continuation": identity(original),
            "status": "prepared", "snapshot": output["id"], "finished_at": now(),
            "finish": {"outcome": "continue", "summary": "prepared", "state": "state",
                       "finish_effects": output["finish_effects"]}}
        path = directory / "result.json"
        write_json(path, {**prepared, "finished_at": "not a timestamp"})
        before = path.read_bytes()
        with self.assertRaises(Denied):
            self.engine.run(self.project, "worker")
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(ready(self.store, "worker"), original)
        write_json(path, prepared)
        head = self.store.get()["id"]
        error = {"run": original["successor"], "role": "worker", "continuation": identity(original),
                 "status": "interrupted", "finished_at": now(), "error": "interrupted after prepare"}
        # An error between preparation and result rewrite cannot redefine the seal.
        write_json(directory / "error.json", {**error, "finish": {**prepared["finish"], "wait_seconds": 30}})
        with self.assertRaises(Denied):
            self.engine.run(self.project, "worker")
        self.assertEqual(read_json(path), prepared)
        self.assertEqual(ready(self.store, "worker"), original)
        write_json(directory / "error.json", error)
        self.assertEqual(self.engine.run(self.project, "worker"), {**prepared, **error})
        self.assertEqual(self.store.get()["id"], head)
        self.assertEqual(self.engine.driver.calls, [])

    def test_settlement_failure_keeps_terminal_for_retry(self):
        original, _ = self.committed()
        driver = ScriptDriver()
        engine = Engine(self.config, driver=driver)
        with patch.object(c, "settle", side_effect=OSError("pointer write failed")):
            terminal = engine.run(self.project, "worker")
        self.assertEqual(ready(self.store, "worker")["successor"], original["successor"])
        self.assertEqual(engine.run(self.project, "worker"), terminal)
        self.assertEqual(len(driver.calls), 1)
        self.assertIsNone(ready(self.store, "worker"))

    def test_recovery_result_write_failure_keeps_same_start_and_intent(self):
        original, _, directory = self.seeded_start()
        before = (directory / "started.json").read_bytes()
        with patch.object(c, "write_json", side_effect=OSError("recovery record failed")):
            with self.assertRaises(OSError):
                self.engine.run(self.project, "worker")
        self.assertEqual((directory / "started.json").read_bytes(), before)
        self.assertEqual(ready(self.store, "worker")["successor"], original["successor"])
        self.assertEqual(self.engine.run(self.project, "worker")["status"], "interrupted")
        self.assertEqual(self.engine.driver.calls, [])

    def test_mismatched_existing_evidence_is_never_overwritten(self):
        original, _, directory = self.seeded_start()
        started = read_json(directory / "started.json")
        started["continuation"]["source_run"] = "0" * 32
        write_json(directory / "started.json", started)
        before = (directory / "started.json").read_bytes()
        with self.assertRaisesRegex(Denied, "start binding mismatch"):
            self.engine.run(self.project, "worker")
        self.assertEqual((directory / "started.json").read_bytes(), before)
        self.assertIsNotNone(ready(self.store, "worker"))
        self.assertEqual(self.engine.driver.calls, [])

    def test_dirty_workspace_refuses_before_start_without_discarding_files(self):
        original, _ = self.committed()
        (self.project.workspace / "app.py").write_bytes(b"uncommitted change\n")
        with self.assertRaisesRegex(Denied, "published workspace tree"):
            self.engine.run(self.project, "worker")
        self.assertEqual((self.project.workspace / "app.py").read_bytes(), b"uncommitted change\n")
        self.assertFalse((self.store.root / "runs" / original["successor"]).exists())
        self.assertEqual(ready(self.store, "worker")["successor"], original["successor"])

    def test_live_start_cannot_be_recovered_during_slot_releasing_retry(self):
        original, _ = self.committed()
        def work(ctx, *_):
            # Same release/re-admit path used by selector retry waits. The
            # separate invocation owner must outlive the admission stack.
            stack = execute.call_args.args[1]
            release = stack.close
            def race():
                release()
                with self.assertRaises(Busy):
                    self.engine.run(self.project, "worker")
                self.assertFalse((ctx.run_dir / "result.json").exists())
                self.assertEqual(ready(self.store, "worker")["successor"], original["successor"])
            with patch.object(stack, "close", race):
                engine._selection_retry_wait(ctx, self.project, stack, ctx.role, "worker", 0)
        driver = ScriptDriver(work)
        engine = Engine(self.config, driver=driver)
        with patch.object(engine, "_execute_loop", wraps=engine._execute_loop) as execute:
            self.assertEqual(engine.run(self.project, "worker")["status"], "completed")
        self.assertEqual(len(driver.calls), 1)
        self.assertEqual(self.engine.driver.calls, [])
        self.assertIsNone(ready(self.store, "worker"))

    def test_failed_atomic_start_write_does_not_create_error_or_consume(self):
        original, _ = self.committed()
        initial = ready(self.store, "worker")
        with patch.object(engine_admission, "write_json", side_effect=OSError("start write failed")):
            with self.assertRaisesRegex(OSError, "start write failed"):
                self.engine.run(self.project, "worker")
        directory = self.store.root / "runs" / original["successor"]
        self.assertEqual(list(directory.iterdir()), [])
        self.assertEqual(identity(ready(self.store, "worker")), identity(initial))
        driver = ScriptDriver()
        self.assertEqual(Engine(self.config, driver=driver).run(
            self.project, "worker")["run"], original["successor"])
        self.assertEqual(len(driver.calls), 1)

    def test_ordinary_continue_runs_once_without_continuation(self):
        def work(ctx, *_):
            ctx.handle("finish", {"outcome": "continue", "summary": "One execution", "next_step": 'Inspect the test result', "state": 'Next\nNext: Inspect the test result'})
        driver = ScriptDriver(work)
        result = Engine(self.config, driver=driver).run(self.project, "worker")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["finish"]["outcome"], "continue")
        self.assertEqual(len(driver.calls), 1)
        self.assertIsNone(ready(self.store, "worker"))
        self.assertNotIn("continuation", read_json(self.store.root / "runs" / result["run"] / "started.json"))

    def test_unbound_directory_and_wrong_terminal_are_not_overwritten(self):
        original, _ = self.committed()
        directory = self.store.root / "runs" / original["successor"]
        write_json(directory / "result.json", {"run": "a" * 32, "role": "worker", "status": "completed"})
        before = (directory / "result.json").read_bytes()
        with self.assertRaisesRegex(Denied, "without a durable start"):
            self.engine.run(self.project, "worker")
        self.assertEqual((directory / "result.json").read_bytes(), before)
        self.assertIsNotNone(ready(self.store, "worker"))
        (directory / "result.json").unlink()
        with self.admitted(self.engine, self.project) as row:
            engine_admission.start_unit(self.store, row, {"run": row["successor"], "role": "worker",
                                    "snapshot": row["current_snapshot"], "started_at": now()})
        write_json(directory / "result.json", {
            "run": "a" * 32, "role": "worker", "status": "interrupted", "error": "failed",
            "snapshot": row["current_snapshot"], "continuation": identity(row), "finished_at": now()})
        before = (directory / "result.json").read_bytes()
        with self.assertRaises(Denied):
            self.engine.run(self.project, "worker")
        self.assertEqual((directory / "result.json").read_bytes(), before)
        self.assertEqual(self.engine.driver.calls, [])


class ChainedContinuationTests(ContinuationFixture):
    """One executing root plus one next yield; no scheduler yield producer."""

    def running_parent(self):
        self.committed()
        with self.admitted(self.engine, self.project) as parent:
            engine_admission.start_unit(self.store, parent, {
                "run": parent["successor"], "role": "worker",
                "snapshot": parent["current_snapshot"],
                "started_at": "2020-01-01T00:00:00+00:00"})
        return parent

    def next_seal(self, parent):
        current = self.store.get()
        seal = self.store.create(self.store.capture_files(self.project.workspace),
            goal=current["goal"], state="state", run=parent["successor"],
            outcome="continue", summary="next yield", author="worker", parent=current["id"])

        if "source_run" in parent:
            self.prepare(seal, parent)
        return seal

    def publish_child(self, parent, seal):
        self.store.publish(seal, yielded_by=("worker", parent["successor"]))
        return next(row for row in self.rows() if row["source_run"] == parent["successor"])

    def child(self, parent, *, commit=True):
        seal = self.next_seal(parent)
        return (self.publish_child(parent, seal) if commit else None), seal

    def terminal(self, parent):
        path = self.store.root / "runs" / parent["successor"] / "result.json"
        result = {**read_json(path), "status": "completed"}
        write_json(path, result)
        return result

    def rows(self, store=None):
        return PendingUnits(snapshot_module.pointer_at((store or self.store).root)).rows

    def reverse_rows(self):
        pointer = snapshot_module.pointer_at(self.store.root)
        pointer["continuations"]["entries"].reverse()
        write_json(self.store.root / "current.json", pointer)

    def test_child_publication_keeps_parent_first_and_replay_is_noop(self):
        parent = self.running_parent()
        child, seal = self.child(parent)
        self.assertEqual(child["source_run"], parent["successor"])
        self.reverse_rows()
        self.assertEqual([identity(r) for r in self.rows()],
                         [identity(parent), identity(child)])
        self.assertEqual(identity(ready(self.store, "worker")), identity(parent))
        pointer = snapshot_module.pointer_at(self.store.root)
        self.store.publish(seal, yielded_by=("worker", parent["successor"]))
        self.assertEqual(snapshot_module.pointer_at(self.store.root), pointer)
        with patch.object(self.engine, "_admit", side_effect=AssertionError("child admitted")):
            with self.admitted(self.engine, self.project, expected=child) as stale:
                self.assertIsNone(stale)
        self.assertEqual(identity(ready(self.store, "worker")), identity(parent))

    def test_only_atomic_terminal_parent_settlement_exposes_committed_child(self):
        parent = self.running_parent()
        child, seal = self.child(parent)
        self.reverse_rows()
        self.assertFalse(c.settle(self.store, parent))
        self.assertEqual(identity(ready(self.store, "worker")), identity(parent))
        self.terminal(parent)
        directory = self.store.root / "runs" / child["successor"]
        with self.assertRaises(Denied):
            c.recover(self.store, child)
        with self.assertRaises(Denied):
            engine_admission.start_unit(self.store, {**child, "current_snapshot": seal["id"]}, {
                "run": child["successor"], "role": "worker", "snapshot": seal["id"],
                "started_at": now()})
        self.assertFalse(directory.exists())
        self.assertTrue(c.settle(self.store, parent))
        self.assertEqual(ready(self.store, "worker"), child)
        self.assertTrue(c.settle(self.store, parent))  # Exact identity, not first role match.
        self.assertEqual(len(self.rows()), 1)
        with self.admitted(self.engine, self.project, expected=parent) as stale:
            self.assertIsNone(stale)
        with self.admitted(self.engine, self.project, expected=child) as reserved:
            self.assertEqual(identity(reserved), identity(child))

    def test_malformed_parent_terminal_cannot_expose_child(self):
        parent = self.running_parent()
        _, seal = self.child(parent)
        result = self.terminal(parent)
        path = self.store.root / "runs" / parent["successor"] / "result.json"
        pointer = snapshot_module.pointer_at(self.store.root)
        for changed in ({"run": uuid.uuid4().hex}, {"snapshot": "a" * 64},
                        {"continuation": {}}, {"finished_at": "not a time"}):
            with self.subTest(changed=changed):
                write_json(path, {**result, **changed})
                with self.assertRaises(Denied):
                    c.settle(self.store, parent)
                self.assertEqual(snapshot_module.pointer_at(self.store.root), pointer)

    def test_settlement_faults_before_and_after_commit_restart_without_child_loss(self):
        parent = self.running_parent()
        child, seal = self.child(parent)
        self.terminal(parent)
        original = snapshot_module.pointer_at(self.store.root)
        broken = {**original, "snapshot": parent["snapshot"]}
        write_json(self.store.root / "current.json", broken)
        with self.assertRaises(Denied):
            c.settle(self.store, parent)
        self.assertEqual(snapshot_module.pointer_at(self.store.root), broken)
        write_json(self.store.root / "current.json", original)
        with patch.object(c, "publish_pointer", side_effect=OSError("before replacement")):
            with self.assertRaises(OSError):
                c.settle(self.store, parent)
        self.assertEqual(snapshot_module.pointer_at(self.store.root), original)
        restarted = Project(self.config, self.project.name).snapshots
        self.assertEqual(identity(ready(restarted, "worker")), identity(parent))
        def after_commit(*args, **kwargs):
            publish_pointer(*args, **kwargs)
            raise OSError("after replacement")
        with patch.object(c, "publish_pointer", side_effect=after_commit):
            with self.assertRaises(OSError):
                c.settle(restarted, parent)
        reopened = Project(self.config, self.project.name).snapshots
        self.assertEqual(ready(reopened, "worker"), child)
        self.assertTrue(c.settle(reopened, parent))
        self.assertEqual(len(self.rows(reopened)), 1)

    def test_child_publication_pointer_faults_are_idempotent(self):
        parent = self.running_parent()
        seal = self.next_seal(parent)
        original = snapshot_module.pointer_at(self.store.root)
        path = self.store.root / "runs" / parent["successor"] / "result.json"
        prepared = read_json(path)
        write_json(path, {**prepared, "continuation": {}})
        with self.assertRaises(Denied):
            self.publish_child(parent, seal)
        self.assertEqual(snapshot_module.pointer_at(self.store.root), original)
        write_json(path, prepared)
        with patch.object(snapshot_module, "publish_pointer", side_effect=OSError("before replacement")):
            with self.assertRaises(OSError):
                self.store.publish(seal, yielded_by=("worker", parent["successor"]))
        self.assertEqual(snapshot_module.pointer_at(self.store.root), original)
        self.assertEqual(len(self.rows()), 1)
        def after_commit(*args, **kwargs):
            publish_pointer(*args, **kwargs)
            raise OSError("after replacement")
        with patch.object(snapshot_module, "publish_pointer", side_effect=after_commit):
            with self.assertRaises(OSError):
                self.store.publish(seal, yielded_by=("worker", parent["successor"]))
        restarted = Project(self.config, self.project.name).snapshots
        rows = self.rows(restarted)
        self.assertEqual(len(rows), 2)
        child = rows[1]
        self.assertEqual(child["source_run"], parent["successor"])
        pointer = snapshot_module.pointer_at(restarted.root)
        restarted.publish(seal, yielded_by=("worker", parent["successor"]))
        self.assertEqual(snapshot_module.pointer_at(restarted.root), pointer)
        self.assertEqual(identity(ready(restarted, "worker")), identity(parent))

    def test_crash_before_child_publication_leaves_no_child_intent(self):
        parent = self.running_parent()
        _, seal = self.child(parent, commit=False)
        with patch.object(snapshot_module, "publish_pointer", side_effect=OSError("before commit")):
            with self.assertRaises(OSError):
                self.store.publish(seal, yielded_by=("worker", parent["successor"]))
        restarted = Project(self.config, self.project.name)
        self.assertEqual(restarted.snapshots.get()["id"], parent["snapshot"])
        self.assertEqual([identity(r) for r in self.rows(restarted.snapshots)],
                         [identity(parent)])
        with self.admitted(Engine(self.config), restarted) as root:
            self.assertEqual(identity(root), identity(parent))
            self.assertEqual(c.recover(restarted.snapshots, root)["status"], "interrupted")
        self.assertEqual(self.rows(restarted.snapshots), [])
        self.assertIsNone(ready(restarted.snapshots, "worker"))
        with self.admitted(Engine(self.config), restarted) as missing:
            self.assertIsNone(missing)

    def test_crash_after_child_publication_recovers_parent_then_reserves_child_once(self):
        parent = self.running_parent()
        seal = self.next_seal(parent)
        def after_commit(*args, **kwargs):
            publish_pointer(*args, **kwargs)
            raise OSError("after commit")
        with patch.object(snapshot_module, "publish_pointer", side_effect=after_commit):
            with self.assertRaises(OSError):
                self.store.publish(seal, yielded_by=("worker", parent["successor"]))
        restarted = Project(self.config, self.project.name)
        rows = self.rows(restarted.snapshots)
        self.assertEqual(len(rows), 2)
        child = rows[1]
        with self.admitted(Engine(self.config), restarted) as root:
            self.assertEqual(identity(root), identity(parent))
            # The published child proves execution even if its parent's
            # run directory was lost. Never re-dispatch that parent.
            start = self.store.root / "runs" / parent["successor"] / "started.json"
            evidence = read_json(start)
            start.unlink()
            with self.assertRaises(Denied):
                c.recover(restarted.snapshots, root)
            write_json(start, evidence)
            c.recover(restarted.snapshots, root)
        self.assertEqual(ready(restarted.snapshots, "worker"), child)
        errors = []
        def competing_wake():
            try:
                with self.admitted(Engine(self.config), restarted):
                    errors.append("unexpected admission")
            except Busy:
                errors.append("busy")
        with self.admitted(Engine(self.config), restarted) as root:
            self.assertEqual(identity(root), identity(child))
            thread = threading.Thread(target=competing_wake)
            thread.start()
            thread.join(60)
            self.assertFalse(thread.is_alive())
            self.assertEqual(errors, ["busy"])
            engine_admission.start_unit(restarted.snapshots, root, {
                "run": child["successor"], "role": "worker", "snapshot": seal["id"],
                "started_at": now()})
        with self.admitted(Engine(self.config), restarted) as root:
            self.assertEqual(c.recover(restarted.snapshots, root)["status"], "interrupted")
        self.assertEqual(self.rows(restarted.snapshots), [])

    def test_child_requires_exact_durable_parent_start(self):
        original, _ = self.committed()
        seal = self.next_seal(original)
        with self.admitted(self.engine, self.project) as parent:
            pass
        with self.assertRaisesRegex(Denied, "Invalid unit start"):
            self.publish_yield(parent["successor"], seal)
        write_json(self.store.root / "runs" / parent["successor"] / "started.json", {
            "run": parent["successor"], "role": "worker", "snapshot": parent["current_snapshot"],
            "started_at": now(), "continuation": {}})
        with self.assertRaisesRegex(Denied, "start binding"):
            self.publish_yield(parent["successor"], seal)
        unrelated_source, unrelated_seal = self.seal()
        with self.assertRaisesRegex(Busy, "pending continuation"):
            self.publish_yield(unrelated_source, unrelated_seal)
        self.assertEqual(len(self.rows()), 1)

    def test_full_two_row_chain_refuses_another_intent_without_overwrite(self):
        parent = self.running_parent()
        child, seal = self.child(parent)
        original = snapshot_module.pointer_at(self.store.root)
        for source in (child["source_run"], child["successor"], uuid.uuid4().hex):
            different = self.next_seal({"successor": source})
            with self.assertRaisesRegex(Busy, "pending continuation"):
                self.publish_yield(source, different)
        self.assertEqual(snapshot_module.pointer_at(self.store.root), original)
        self.store.publish(seal, yielded_by=("worker", child["source_run"]))
        self.assertEqual(snapshot_module.pointer_at(self.store.root), original)

    def test_malformed_unrelated_and_deep_chain_metadata_fail_closed(self):
        parent = self.running_parent()
        child, _ = self.child(parent)
        parent = identity(parent)
        def changed(row, **updates):
            row = {**row, **updates}
            row["successor"] = successor(row["role"], row["source_run"], row["snapshot"])
            return row
        grandchild = changed(child, source_run=child["successor"])
        invalid = [
            [parent, changed(child, source_run=uuid.uuid4().hex)],
            [parent, changed(child, role="reporter")],
            [parent, {**child, "extra": True}],
            [parent, {**child, "successor": uuid.uuid4().hex}],
            [parent, child, grandchild],
        ]
        self.assertEqual(PendingUnits({"continuations": {"version": 2, "entries": [child, parent]}}).rows,
                         [parent, child])
        pointer = snapshot_module.pointer_at(self.store.root)
        for rows in invalid:
            with self.subTest(rows=rows):
                malformed = {**pointer, "continuations": {"version": 2, "entries": rows}}
                with self.assertRaises(Denied):
                    PendingUnits(malformed)
                write_json(self.store.root / "current.json", malformed)
                with self.assertRaises(Denied):
                    ready(self.store, "worker")
                self.assertFalse(storage_runs.plan(self.project)["complete"])
        write_json(self.store.root / "current.json", pointer)

    def test_parent_retirement_allows_the_next_bounded_pair(self):
        parent = self.running_parent()
        child, seal = self.child(parent)
        self.terminal(parent)
        self.assertTrue(c.settle(self.store, parent))
        with self.admitted(self.engine, self.project) as reserved:
            engine_admission.start_unit(self.store, reserved, {
                "run": reserved["successor"], "role": "worker", "snapshot": seal["id"],
                "started_at": "2020-01-01T00:00:00+00:00"})
        grandchild, next_seal = self.child(reserved)
        self.assertEqual(len(self.rows()), 2)
        self.assertEqual(identity(ready(self.store, "worker")), identity(child))
        # Even an old-parent settlement replay must not consume either new row.
        self.assertTrue(c.settle(self.store, parent))
        self.terminal(reserved)
        self.assertTrue(c.settle(self.store, reserved))
        self.assertEqual(ready(self.store, "worker"), grandchild)

    def test_chain_retention_pins_both_seals_and_all_three_run_identities(self):
        parent = self.running_parent()
        child, seal = self.child(parent)
        self.terminal(parent)
        write_json(self.store.root / "runs" / parent["source_run"] / "result.json", {
            "run": parent["source_run"], "role": "worker", "snapshot": parent["snapshot"],
            "status": "completed", "finished_at": "2020-01-01T00:00:01+00:00",
            "finish": {"outcome": "continue", "summary": "yield", "state": "state"}})
        with self.admitted(self.engine, self.project) as root:
            self.assertEqual(identity(root), identity(parent))
        # An existing third run directory must be pinned even before it is runnable.
        write_json(self.store.root / "runs" / child["successor"] / "started.json", {
            "run": child["successor"], "role": "worker", "snapshot": seal["id"],
            "started_at": "2020-01-01T00:00:00+00:00"})
        write_json(self.store.root / "runs" / child["successor"] / "result.json", {
            "run": child["successor"], "role": "worker", "snapshot": seal["id"],
            "status": "interrupted", "error": "interrupted", "finished_at": "2020-01-01T00:00:01+00:00"})
        self.store.history_index = 1
        _, later = self.seal(outcome="wait", role="reporter")
        self.store.publish(later)
        self.assertNotIn(parent["snapshot"], self.store._history_ids())
        self.assertNotIn(seal["id"], self.store._history_ids())
        planned = storage_runs.plan(self.project)
        self.assertTrue(planned["complete"], planned)
        self.assertEqual(planned["pinned_runs"], 3)
        self.assertEqual(planned["runs"], [])
        self.assertEqual(audit(self.project)["snapshots"]["live"], 3)

    def test_terminal_child_evidence_cannot_settle_a_nonroot_identity(self):
        parent = self.running_parent()
        child, seal = self.child(parent)
        directory = self.store.root / "runs" / child["successor"]
        write_json(directory / "started.json", {
            "run": child["successor"], "role": "worker", "snapshot": seal["id"],
            "started_at": "2020-01-01T00:00:00+00:00", "continuation": identity(child)})
        write_json(directory / "result.json", {
            "run": child["successor"], "role": "worker", "snapshot": seal["id"],
            "status": "interrupted", "error": "interrupted", "finished_at": "2020-01-01T00:00:01+00:00",
            "continuation": identity(child)})
        self.reverse_rows()
        original = snapshot_module.pointer_at(self.store.root)
        with self.assertRaisesRegex(Denied, "settlement binding"):
            c.settle(self.store, child)
        self.assertEqual(snapshot_module.pointer_at(self.store.root), original)
