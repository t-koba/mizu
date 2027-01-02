"""Synthetic completed-run retention: no engines, network or installed state."""
import dataclasses
import datetime as dt
import json
import os
import shutil
import uuid
from unittest import mock

from support import Fixture
from mizu.config import load
from mizu.errors import Busy, ConfigError, Denied
from mizu.fs import digest, lock
from mizu.kernel import parse_queues
from mizu.web import Web
from support import history_write_json as write_json
from mizu.storage import backup, prune, reclaim
from mizu import storage_runs as runs

CLOCK = 2_000_000_000
DAY = 86400


def stamp(epoch):
    return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).isoformat()


class CompletedRunRetentionTests(Fixture):
    def setUp(self):
        super().setUp()
        self.addCleanup(mock.patch.stopall)
        mock.patch.object(runs.time, "time", return_value=CLOCK).start()

    def run_record(self, age=40, *, parent=None, terminal="result.json", status=None):
        run = uuid.uuid4().hex
        directory = self.project.root / "runs" / run
        started = {"run": run, "role": "worker", "snapshot": "a" * 64,
                   "started_at": stamp(CLOCK - age * DAY)}
        result = {"run": run, "role": "worker", "snapshot": "a" * 64,
                  "finished_at": stamp(CLOCK - age * DAY + 1),
                  "status": status or "completed"}
        if parent:
            started["parent_run"] = parent
            result["parent_run"] = parent
        if terminal == "child.json":
            result.update(answer="answer", snapshot="a" * 64, profile="primary")
        elif terminal == "error.json":
            result.update(status=status or "interrupted", error="failure")
        else:
            result["finish"] = {"outcome": "done", "summary": "done", "state": ""}
        write_json(directory / "started.json", started)
        if terminal:
            write_json(directory / terminal, result)
        return run

    def read(self, run, name):
        return json.loads((self.project.root / "runs" / run / name).read_bytes())

    def change(self, run_id, name, **fields):
        write_json(self.project.root / "runs" / run_id / name, {**self.read(run_id, name), **fields})

    def preview(self):
        result = prune(self.project)["run_retention"]
        self.assertTrue(result["complete"], result)
        return result

    def candidates(self):
        return set(self.preview()["runs"])

    def policy(self, days):
        self.project.config = dataclasses.replace(self.project.config,
                            limits=dataclasses.replace(self.config.limits, run_retention_days=days))

    def test_live_receipt_stays_local_until_its_run_is_selected_for_retirement(self):
        cases = ((0, 10, False), (31, 10, False), (31, 40, True))
        for index, (days, age, pinned) in enumerate(cases):
            with self.subTest(days=days, age=age, pinned=pinned):
                run = self.run_record(age=age)
                raw = b"still local"
                web = Web(self.config.web, self.config.data / "web-cache",
                          self.project.root / "runs" / run / "sources", "worker", run=run)
                receipt = web.retain("fetch", {
                    "url": "https://example.org/local", "final_url": "https://example.org/local",
                    "content_type": "text/plain", "text": raw.decode(), "sha256": digest(raw),
                    "trust": "external-untrusted"}, raw)
                address = f"{run}:{receipt['receipt_id']}"
                self.project.work_items.create(idempotency_key=f"local-source-{index}",
                                               title="Retain local source", actor="worker",
                                               source_refs=[address])
                self.policy(days)
                if pinned:
                    write_json(self.project.root / "active" / f"{run}.json", {"run": run})

                preview = self.preview()
                self.assertEqual(preview["source_archive_count"], 0)
                self.assertNotIn(run, preview["runs"])
                prune(self.project, apply=True)
                local = self.project.root / "runs" / run / "sources" / receipt["receipt_id"]
                archived = self.project.root / "source-receipts" / run / "sources" / receipt["receipt_id"]
                self.assertTrue((local / "receipt.json").is_file())
                self.assertFalse(archived.exists())
                self.assertEqual(web.replay(receipt["receipt_id"], "fetch")["text"], raw.decode())

    def test_source_refs_archive_only_cited_receipt_and_release_after_last_owner(self):
        run = self.run_record(age=40)
        raw = b"cited source body"
        web = Web(self.config.web, self.config.data / "web-cache",
                  self.project.root / "runs" / run / "sources", "worker", run=run)
        receipt = web.retain("fetch", {
            "url": "https://example.org/source", "final_url": "https://example.org/source",
            "content_type": "text/plain", "text": raw.decode(), "sha256": digest(raw),
            "trust": "external-untrusted"}, raw)
        address = f"{run}:{receipt['receipt_id']}"
        item = self.project.work_items.create(idempotency_key="retain-source", title="Retain source",
                                               actor="worker", source_refs=[address])["record"]["work_item"]

        preview = prune(self.project)["run_retention"]
        self.assertTrue(preview["complete"])

        declarations = parse_queues({"source_refs": {
            "write": ["host"], "read": ["host"], "remove": ["host"], "retain_days": 0,
            "schema": {"source": {"type": "source_ref", "required": True}}}})
        self.project.config = dataclasses.replace(
            self.project.config, queues={**self.project.config.queues, **declarations})
        self.project._kernel_queues = None
        message = self.project.kernel_queues.append("source_refs", {"source": address}, "host")

        preview = self.preview()
        self.assertEqual(preview["source_archive_count"], 1)
        self.assertIn(run, preview["runs"])
        prune(self.project, apply=True)
        archive = self.project.root / "source-receipts" / run / "sources" / receipt["receipt_id"]
        self.assertFalse((self.project.root / "runs" / run).exists())
        self.assertTrue((archive / "receipt.json").is_file())

        reader = self.context("searcher")
        with self.assertRaises(Denied):
            reader._op_fetch({"receipt_id": receipt["receipt_id"], "run": run})
        reader.role = dataclasses.replace(reader.role, fetch_receipt_sources="any")
        replay = reader._op_fetch({"receipt_id": receipt["receipt_id"], "run": run})
        self.assertEqual(replay["text"], raw.decode())
        self.assertEqual(replay["producer_run"], run)

        archived_body = archive / "payload" / "body"
        saved_body = archived_body.read_bytes()
        os.chmod(archived_body, 0o600)
        archived_body.write_bytes(b"x" * len(saved_body))
        with self.assertRaises(Denied):
            reader._op_fetch({"receipt_id": receipt["receipt_id"], "run": run})
        archived_body.write_bytes(saved_body)
        os.chmod(archived_body, 0o400)

        # An incomplete archive must not fall back to an otherwise valid local copy.
        saved_record = (archive / "receipt.json").read_bytes()
        local = self.project.root / "runs" / run / "sources" / receipt["receipt_id"]
        (local / "payload").mkdir(parents=True)
        (local / "receipt.json").write_bytes(saved_record)
        (local / "payload" / "body").write_bytes((archive / "payload" / "body").read_bytes())
        (archive / "receipt.json").unlink()
        with self.assertRaises(Denied):
            reader._op_fetch({"receipt_id": receipt["receipt_id"], "run": run})
        (archive / "receipt.json").write_bytes(saved_record)
        shutil.rmtree(local)

        self.project.kernel_queues.remove(message["id"], "host")
        prune(self.project, apply=True)
        self.assertTrue(archive.exists())  # the unfinished item still cites it
        self.project.work_items.transition(item["id"], expected_rev=1, status="dropped",
                                           actor="worker", reason="No longer needed")
        prune(self.project, apply=True)
        self.assertFalse(archive.exists())

    def test_missing_live_source_receipt_refuses_run_retention(self):
        run = self.run_record(age=40)
        address = f"{run}:{'b' * 64}"
        self.project.work_items.create(idempotency_key="missing-source", title="Missing source",
                                       actor="worker", source_refs=[address])
        preview = prune(self.project)["run_retention"]
        self.assertFalse(preview["complete"])
        with self.assertRaises(Denied):
            prune(self.project, apply=True)
        self.assertTrue((self.project.root / "runs" / run).is_dir())

    def test_corrupt_live_source_payload_refuses_run_retention(self):
        run = self.run_record(age=40)
        raw = b"source bytes"
        web = Web(self.config.web, self.config.data / "web-cache",
                  self.project.root / "runs" / run / "sources", "worker", run=run)
        receipt = web.retain("fetch", {
            "url": "https://example.org/source", "final_url": "https://example.org/source",
            "content_type": "text/plain", "text": raw.decode(), "sha256": digest(raw),
            "trust": "external-untrusted"}, raw)
        self.project.work_items.create(idempotency_key="corrupt-source", title="Corrupt source",
                                       actor="worker", source_refs=[f"{run}:{receipt['receipt_id']}"])
        body = (self.project.root / "runs" / run / "sources" / receipt["receipt_id"] /
                "payload" / "body")
        os.chmod(body, 0o600)
        body.write_bytes(b"corrupt")
        preview = prune(self.project)["run_retention"]
        self.assertFalse(preview["complete"])
        with self.assertRaises(Denied):
            prune(self.project, apply=True)
        self.assertTrue((self.project.root / "runs" / run).is_dir())

    def test_empty_archive_directories_are_reclaimed(self):
        orphan = self.project.root / "source-receipts" / ("c" * 32) / "sources"
        orphan.mkdir(parents=True)
        preview = prune(self.project)["run_retention"]
        self.assertEqual(preview["source_empty_count"], 1)
        prune(self.project, apply=True)
        self.assertFalse((self.project.root / "source-receipts").exists())

    def test_policy_defaults_zero_and_config_boundaries(self):
        self.assertEqual(load(self.file).limits.run_retention_days, 31)
        old = self.run_record(age=4000)
        self.policy(0)
        self.assertEqual(self.candidates(), set())
        self.policy(3650)
        self.assertEqual(self.candidates(), {old})
        original = self.file.read_text()
        for value in ("0", "3650", "-1", "3651", "true", '"31"', "31.0"):
            with self.subTest(value=value):
                self.file.write_text(original.replace("run_retention_days = 31", "run_retention_days = " + value))
                if value in ("0", "3650"):
                    self.assertEqual(load(self.file).limits.run_retention_days, int(value))
                else:
                    with self.assertRaises(ConfigError):
                        load(self.file)
        self.file.write_text(original)

    def test_strict_age_boundary_started_clock_and_unknown_envelopes(self):
        old, boundary, younger = self.run_record(31 + 1 / DAY), self.run_record(31), self.run_record(30)
        kept = [boundary, younger, self.run_record(-1), self.run_record(40, terminal=None),
                self.run_record(status="unknown")]
        for fields in ({"started_at": "bad"}, {"started_at": "2000-01-01T00:00:00"},
                       {"run": "wrong"}, {"snapshot": "bad"}):
            run = self.run_record()
            self.change(run, "started.json", **fields)
            kept.append(run)
        bad_result = self.run_record()
        self.change(bad_result, "result.json", snapshot=None)
        kept.append(bad_result)
        run = self.run_record()
        self.change(run, "result.json", finish={"outcome": "unknown"})
        kept.append(run)
        future = self.run_record()
        self.change(future, "result.json", finished_at=stamp(CLOCK + DAY))
        kept.append(future)
        self.assertEqual(self.candidates(), {old})
        prune(self.project, apply=True)
        self.assertFalse((self.project.root / "runs" / old).exists())
        self.assertTrue(all((self.project.root / "runs" / run).is_dir() for run in kept))

    def test_known_error_and_bounded_results_are_terminal(self):
        error = self.run_record(terminal="error.json", status="bounded")
        bounded = self.run_record(status="bounded")
        self.change(bounded, "result.json", error="deadline")
        malformed = self.run_record(terminal="error.json")
        self.change(malformed, "error.json", finish={"outcome": "done"})
        parent = self.run_record()
        child = self.run_record(parent=parent, terminal="child.json", status="bounded")
        self.assertEqual(self.candidates(), {error, bounded})  # missing bound is ambiguous
        self.change(child, "child.json", bound="deadline")
        self.assertEqual(self.candidates(), {error, bounded, parent, child})

    def test_source_error_envelopes_and_unknown_statuses(self):
        parent = self.run_record(age=1)
        ordinary = self.run_record(terminal="error.json", status="interrupted")
        self.change(ordinary, "error.json", publication="not_published", durability="confirmed")
        bounded = self.run_record(status="bounded")
        self.change(bounded, "result.json", error="deadline", bound="deadline",
                    publication="not_published", code_digest="a" * 64, model={}, activity={})
        child = self.run_record(parent=parent, terminal="error.json", status="bounded")
        self.change(child, "error.json", profile="primary", snapshot="a" * 64)
        # Child failure is valid, but the young parent keeps its component.
        self.assertEqual(self.candidates(), {ordinary, bounded})
        for name, status in (("error.json", "completed"), ("result.json", "failed"),
                             ("result.json", "deferred"), ("result.json", "running")):
            bad = self.run_record(terminal=name, status=status)
            self.assertNotIn(bad, self.candidates())

    def test_conflicting_terminal_envelopes_keep_runs(self):
        parent = self.run_record()
        free = self.run_record()
        kept = [parent]
        for terminal in ("result.json", "child.json"):
            with self.subTest(terminal=terminal):
                run = self.run_record(parent=parent if terminal != "result.json" else None,
                                      terminal=terminal)
                error = {"run": run, "role": "worker", "status": "interrupted",
                         "finished_at": stamp(CLOCK - 40 * DAY + 2), "error": "rewrite failed"}
                write_json(self.project.root / "runs" / run / "error.json", error)
                kept.append(run)
        self.assertEqual(self.candidates(), {free})
        prune(self.project, apply=True)
        self.assertFalse((self.project.root / "runs" / free).exists())
        self.assertTrue(all((self.project.root / "runs" / run).is_dir() for run in kept))

    def test_runtime_interrupted_result_must_merge_the_same_error(self):
        valid = self.run_record()
        error = {"run": valid, "role": "worker", "status": "interrupted",
                 "finished_at": stamp(CLOCK - 40 * DAY + 2), "error": "postprocessing failed",
                 "publication": "not_published", "durability": "confirmed"}
        write_json(self.project.root / "runs" / valid / "error.json", error)
        self.change(valid, "result.json", **error)
        self.assertEqual(self.candidates(), {valid})
        for fields in ({"error": "different"}, {"finished_at": stamp(CLOCK - 40 * DAY + 3)},
                       {"publication": "published"}, {"status": "bounded"}):
            with self.subTest(fields=fields):
                self.change(valid, "result.json", **{**error, **fields})
                self.assertEqual(self.candidates(), set())
        # Two bounded envelopes are not a runtime error/result rewrite either.
        self.change(valid, "error.json", status="bounded")
        self.assertEqual(self.candidates(), set())
        self.change(valid, "error.json", **error)
        self.change(valid, "result.json", **error)
        prune(self.project, apply=True)
        self.assertFalse((self.project.root / "runs" / valid).exists())

    def test_nested_links_and_young_or_incomplete_member_keep_component(self):
        a = self.run_record()
        b = self.run_record(parent=a, terminal="child.json")
        c = self.run_record(parent=b, terminal="child.json", age=1)
        free = self.run_record()
        self.assertEqual(self.candidates(), {free})
        self.change(c, "started.json", started_at=stamp(CLOCK - 40 * DAY))
        self.change(c, "child.json", finished_at=stamp(CLOCK - 39 * DAY))
        self.assertEqual(self.candidates(), {a, b, c, free})
        (self.project.root / "runs" / c / "child.json").unlink()
        self.assertEqual(self.candidates(), {free})

    def test_parent_side_links_and_pin_anywhere_keep_whole_component(self):
        a, b, c = [self.run_record() for _ in range(3)]
        write_json(self.project.root / "runs" / a / "children" / "one.json", {"answers": [{"run": b}]})
        write_json(self.project.root / "runs" / b / "children" / "one.json", {"answers": [{"run": c}]})
        write_json(self.project.root / "active" / "worker.json", {"run": c})
        self.assertEqual(self.candidates(), set())
        (self.project.root / "active" / "worker.json").unlink()
        planned = runs.plan(self.project)
        self.assertEqual(planned["component_count"], 1)
        self.assertEqual(planned["runs"], sorted([a, b, c]))
        prune(self.project, apply=True)
        self.assertTrue(all(not (self.project.root / "runs" / r).exists() for r in (a, b, c)))

    def test_symlink_and_hardlink_reference_fail_closed(self):
        old = self.run_record()
        target = self.root / "reference.json"
        write_json(target, {"run": old})
        path = self.project.root / "active" / "worker.json"
        path.parent.mkdir(exist_ok=True)
        for kind in ("symlink", "hardlink"):
            try:
                os.symlink(target, path) if kind == "symlink" else os.link(target, path)
            except OSError:
                continue  # Windows can require an operator symlink privilege.
            self.assertFalse(prune(self.project)["run_retention"]["complete"])
            with self.assertRaises(Denied):
                prune(self.project, apply=True)
            path.unlink()

    def test_bad_nested_link_is_incomplete_and_systemic_io_propagates(self):
        old = self.run_record()
        write_json(self.project.root / "runs" / old / "children" / "one.json", {"answers": [{"run": None}]})
        self.assertFalse(prune(self.project)["run_retention"]["complete"])
        with self.assertRaises(Denied):
            prune(self.project, apply=True)
        with mock.patch.object(runs.Scan, "record", side_effect=OSError("disk failure")):
            with self.assertRaisesRegex(OSError, "disk failure"):
                prune(self.project, apply=True)

    def test_entry_and_read_byte_bounds(self):
        names = {self.run_record() for _ in range(runs.PREVIEW_ROWS + 1)}
        preview = self.preview()
        self.assertEqual(preview["run_count"], len(names))
        self.assertEqual(len(preview["runs"]), runs.PREVIEW_ROWS)
        self.assertTrue(preview["truncated"])
        # An entry bound protects one listing entry, never the pass total:
        # each run is read and removed as its own step.
        with mock.patch.object(runs, "MAX_ENTRIES", 1):
            self.assertTrue(prune(self.project)["run_retention"]["complete"])
            applied = prune(self.project, apply=True)
            self.assertTrue(applied["run_retention"]["complete"], applied["run_retention"])
        self.assertEqual(list((self.project.root / "runs").iterdir()), [])
        # A byte bound protects one read; it never decides the size of what the
        # deployment keeps or of the audit that reports it.
        survivor = self.run_record()
        with mock.patch.object(runs, "MAX_BYTES", 1):
            self.assertFalse(prune(self.project)["run_retention"]["complete"])
        self.assertTrue((self.project.root / "runs" / survivor).is_dir())

    def test_a_pass_total_never_refuses_the_deletion_it_enforces(self):
        # Each run has more journal rows than one pass may read: the carried
        # facts must survive their own size, or the same pass restarts forever.
        names = {self.run_record() for _ in range(3)}
        for run in names:
            for index in range(2):
                write_json(self.project.root / "runs" / run / "children" / f"{index}.json",
                           {"answers": []})
        with mock.patch.object(runs, "MAX_ENTRIES", 5):
            for _ in range(10):
                applied = prune(self.project, apply=True)
                if applied["run_retention"]["complete"]:
                    break
        self.assertTrue(applied["run_retention"]["complete"], applied["run_retention"])
        self.assertFalse(any((self.project.root / "runs" / run).is_dir() for run in names))

    def test_live_pins_are_not_capped_by_one_pass_budget(self):
        names = sorted(self.run_record() for _ in range(4))
        for run in names[:3]:
            write_json(self.project.root / "active" / f"{run}.json", {"run": run})
            write_json(self.project.root / "selection" / f"{run}-wait.json",
                       {"version": 1, "fingerprint": "b" * 64, "run": run})
        with mock.patch.object(runs, "MAX_ENTRIES", 2):
            applied = prune(self.project, apply=True)
        self.assertTrue(applied["run_retention"]["complete"], applied["run_retention"])
        self.assertEqual({path.name for path in (self.project.root / "runs").iterdir()}, set(names[:3]))

    def test_archived_receipts_beyond_one_step_are_inventoried_and_removed(self):
        self.run_record()
        for index in range(4):
            receipt = (self.project.root / "source-receipts" / uuid.uuid4().hex
                       / "sources" / f"{index:064x}")
            write_json(receipt / "receipt.json", {})
        with mock.patch.object(runs, "MAX_ENTRIES", 3):
            applied = prune(self.project, apply=True)
        self.assertTrue(applied["run_retention"]["complete"], applied["run_retention"])
        self.assertFalse((self.project.root / "source-receipts").exists())

    def test_dry_run_is_immutable_and_apply_recomputes(self):
        old = self.run_record()
        before = {p.relative_to(self.project.root): p.read_bytes() for p in self.project.root.rglob("*")
                  if p.is_file() and "locks" not in p.parts}
        self.assertEqual(self.candidates(), {old})
        after = {p.relative_to(self.project.root): p.read_bytes() for p in self.project.root.rglob("*")
                 if p.is_file() and "locks" not in p.parts}
        self.assertEqual(before, after)
        write_json(self.project.root / "active" / "worker.json", {"run": old})
        self.assertEqual(prune(self.project, apply=True)["run_retention"]["run_count"], 0)
        self.assertTrue((self.project.root / "runs" / old).exists())

    def test_lock_order_busy_refuses_without_pause_and_other_maintenance_stays_paused(self):
        self.run_record()
        for name in ("workspace.lock", "run-worker.lock", "run-retired-role.lock", "editor-ingest.lock", "run-reviewer.lock"):
            with self.subTest(name=name):
                with lock(self.project.root / "locks" / name):
                    with self.assertRaises(Busy):
                        prune(self.project, apply=True)
        self.assertFalse(self.project.control()["paused"])
        self.assertTrue(prune(self.project, apply=True)["applied"])
        with self.assertRaises(Denied):
            backup(self.project, self.root / "backup.tgz")
        with self.assertRaises(Denied):
            reclaim(self.project, apply=True)

    def test_partial_quarantine_deletion_resumes_without_claiming_success(self):
        old = self.run_record()
        original = runs.shutil.rmtree
        def partial(path, *args, **kwargs):
            if path.name == "runs" and path.parent.name.startswith("retired-"):
                (path / old / "result.json").unlink()
                raise OSError("partial removal")
            return original(path, *args, **kwargs)
        with mock.patch.object(runs.shutil, "rmtree", side_effect=partial):
            with self.assertRaisesRegex(OSError, "partial removal"):
                prune(self.project, apply=True)
        self.assertFalse((self.project.root / "runs" / old).exists())
        self.assertEqual(self.preview()["quarantine_count"], 1)
        self.assertFalse(list((self.project.root / "maintenance").glob("prune-2*.json")))
        prune(self.project, apply=True)
        self.assertEqual(runs.quarantines(self.project), [])
        self.assertEqual(len(list((self.project.root / "maintenance").glob("retired-*.json"))), 1)

    def test_empty_staging_and_completion_unlink_interruptions(self):
        base = self.project.root / "maintenance" / "run-quarantine"
        empty = base / ("staging-" + uuid.uuid4().hex)
        (empty / "runs").mkdir(parents=True)
        self.assertFalse(prune(self.project)["run_retention"]["complete"])
        prune(self.project, apply=True)
        self.assertFalse(empty.exists())
        self.run_record()
        unlink = type(base).unlink
        def interrupt(path, *args, **kwargs):
            result = unlink(path, *args, **kwargs)
            if path.name == "manifest.json" and path.parent.name.startswith("retired-"):
                raise OSError("after completion unlink")
            return result
        with mock.patch("pathlib.Path.unlink", interrupt):
            with self.assertRaisesRegex(OSError, "after completion unlink"):
                prune(self.project, apply=True)
        self.assertEqual(self.preview()["quarantine_count"], 1)
        prune(self.project, apply=True)
        self.assertEqual(runs.quarantines(self.project), [])

    def test_interrupted_staging_manifest_write_recovers_only_atomic_temps(self):
        base = self.project.root / "maintenance" / "run-quarantine"
        stage = base / ("staging-" + uuid.uuid4().hex)
        (stage / "runs").mkdir(parents=True)
        temporary = stage / (runs.ATOMIC_WRITE_TEMP_PREFIX + "interrupted")
        temporary.write_bytes(b"partial manifest")
        self.assertFalse(prune(self.project)["run_retention"]["complete"])
        prune(self.project, apply=True)
        self.assertFalse(stage.exists())

        unexpected = base / ("staging-" + uuid.uuid4().hex)
        (unexpected / "runs").mkdir(parents=True)
        (unexpected / "operator-data").write_bytes(b"preserve")
        with self.assertRaisesRegex(Denied, "Missing run quarantine manifest"):
            prune(self.project, apply=True)
        self.assertTrue((unexpected / "operator-data").is_file())

    def test_large_run_quarantine_intents_and_completion_records_are_replayed(self):
        base = self.project.root / "maintenance" / "run-quarantine"
        intent = {"version": 1, "runs": [f"{index:032x}" for index in range(40_000)],
                  "days": 31, "scanned_at": CLOCK - 1, "plan_sha256": "a" * 64}
        first = base / ("retired-" + uuid.uuid4().hex)
        (first / "runs").mkdir(parents=True)
        write_json(first / "manifest.json", intent)
        completion_only = base / ("retired-" + uuid.uuid4().hex)
        (completion_only / "runs").mkdir(parents=True)
        completion_record = base.parent / (completion_only.name + ".json")
        write_json(completion_record, {"completed_at": CLOCK, "intent": intent})
        self.assertGreater((first / "manifest.json").stat().st_size, runs.RECORD_BYTES)
        self.assertGreater(completion_record.stat().st_size, runs.RECORD_BYTES)

        applied = prune(self.project, apply=True)
        self.assertTrue(applied["run_retention"]["complete"], applied["run_retention"])
        self.assertEqual(runs.quarantines(self.project), [])
        self.assertFalse(first.exists())
        self.assertFalse(completion_only.exists())

        (self.project.root / "runs").mkdir(exist_ok=True)
        staging = base / ("staging-" + uuid.uuid4().hex)
        (staging / "runs").mkdir(parents=True)
        write_json(staging / "manifest.json", intent)
        with self.assertRaisesRegex(Denied, "Missing run during quarantine recovery"):
            prune(self.project, apply=True)
        self.assertTrue((staging / "manifest.json").is_file())

    def test_corrupt_active_reference_and_symlink_reference_directory_refuse(self):
        self.run_record()
        # An unreadable active run pointer hides a live run from retention.
        active = self.project.root / "active"
        active.mkdir(exist_ok=True)
        pointer = active / "worker.json"
        pointer.write_bytes(b"{")
        self.assertFalse(prune(self.project)["run_retention"]["complete"])
        with self.assertRaises(Denied):
            prune(self.project, apply=True)
        pointer.unlink()
        if active.exists():
            active.rmdir()
        external = self.root / "external-active"
        external.mkdir()
        try:
            active.symlink_to(external, target_is_directory=True)
        except OSError:
            return  # Windows may require an operator symlink privilege.
        self.assertFalse(prune(self.project)["run_retention"]["complete"])
        with self.assertRaises(Denied):
            prune(self.project, apply=True)

    def assert_refused_without_deletion(self, expected):
        self.assertFalse(prune(self.project)["run_retention"]["complete"])
        with self.assertRaises(Denied):
            prune(self.project, apply=True)
        self.assertTrue(all((self.project.root / "runs" / r).is_dir() for r in expected))

    def assert_limited_without_run_deletion(self, expected):
        # Capacity bounds refuse run removal but not reference-independent cleanup.
        applied = prune(self.project, apply=True)
        self.assertFalse(applied["run_retention"]["complete"])
        self.assertTrue(applied["run_retention"]["limited"])
        self.assertTrue(all((self.project.root / "runs" / r).is_dir() for r in expected))

    def test_missing_linked_member_refuses_unrelated_deletion(self):
        parent, free = self.run_record(), self.run_record()
        missing = uuid.uuid4().hex
        link = self.project.root / "runs" / parent / "children" / "one.json"
        write_json(link, {"answers": [{"run": missing}]})
        self.assert_refused_without_deletion([parent, free])
        link.unlink()
        self.change(parent, "started.json", parent_run=missing)
        self.assert_refused_without_deletion([parent, free])

    def test_invalid_child_completion_keeps_existing_component(self):
        parent = self.run_record()
        malformed = self.run_record(parent=parent, terminal="child.json")
        self.change(malformed, "child.json", status="interrupted", error="not a sealed answer")
        failed_parent = self.run_record()
        failed = self.run_record(parent=failed_parent, terminal="error.json")
        self.assertEqual(self.candidates(), {failed_parent, failed})
        self.change(failed, "error.json", snapshot="b" * 64)
        self.run_record(parent=self.run_record(), terminal="result.json")
        free = self.run_record()
        self.assertEqual(self.candidates(), {free})

    def test_physical_run_budget_is_separate_from_usage_report_limit(self):
        self.project.config = dataclasses.replace(
            self.config,
            limits=dataclasses.replace(self.config.limits, run_retention_scan_runs=2),
            usage=dataclasses.replace(self.config.usage, runs_scanned=1))
        a, b = self.run_record(), self.run_record()
        self.assertEqual(self.candidates(), {a, b})
        self.project.config = dataclasses.replace(
            self.project.config, usage=dataclasses.replace(self.config.usage, runs_scanned=100000))
        c = self.run_record()
        self.assert_limited_without_run_deletion([a, b, c])

    def test_nested_payload_links_are_never_traversed_or_deleted(self):
        old, free = self.run_record(), self.run_record()
        target = self.root / "external"
        target.mkdir()
        sentinel = target / "sentinel"
        sentinel.write_bytes(b"keep")
        nested = self.project.root / "runs" / old / "input" / "nested"
        nested.mkdir(parents=True)
        link = nested / "link"
        for kind in ("directory", "file", "dangling", "hardlink"):
            with self.subTest(kind=kind):
                try:
                    if kind == "directory":
                        link.symlink_to(target, target_is_directory=True)
                    elif kind == "hardlink":
                        os.link(sentinel, link)
                    else:
                        link.symlink_to(sentinel if kind == "file" else target / "missing")
                except OSError:
                    continue  # Windows can require an operator symlink privilege.
                original = runs.os.scandir
                def guarded(path):
                    self.assertNotEqual(path, link, "must reject the link before descent")
                    return original(path)
                with mock.patch.object(runs.os, "scandir", side_effect=guarded):
                    self.assert_refused_without_deletion([old, free])
                self.assertEqual(sentinel.read_bytes(), b"keep")
                link.unlink()

    def test_quarantine_payload_is_preflighted_before_deletion_or_rollback(self):
        old = self.run_record()
        with mock.patch.object(runs.shutil, "rmtree", side_effect=OSError("interrupted deletion")):
            with self.assertRaisesRegex(OSError, "interrupted deletion"):
                prune(self.project, apply=True)
        leftover, _ = runs.quarantines(self.project)[0]
        target = self.root / "external"
        target.write_bytes(b"keep")
        nested = leftover / "runs" / old / "opaque" / "nested"
        nested.mkdir(parents=True)
        os.link(target, nested / "uninspected")
        free = self.run_record()
        # Zero disables only new expiry, never validation of existing quarantine.
        self.policy(0)
        for prefix in ("retired", "staging"):
            with self.subTest(prefix=prefix):
                if prefix == "staging":
                    leftover = leftover.rename(leftover.with_name(leftover.name.replace("retired-", "staging-")))
                with mock.patch.object(runs.shutil, "rmtree") as remove:
                    with mock.patch("pathlib.Path.rename") as rename:
                        with self.assertRaises(Denied):
                            prune(self.project, apply=True)
                    rename.assert_not_called()
                remove.assert_not_called()
                self.assertTrue((self.project.root / "runs" / free).exists())
                self.assertTrue((leftover / "runs" / old / "result.json").exists())
                self.assertFalse((self.project.root / "runs" / old).exists())
                self.assertEqual(target.read_bytes(), b"keep")
        (leftover / "runs" / old / "opaque" / "nested" / "uninspected").unlink()
        prune(self.project, apply=True)
        self.assertFalse(leftover.exists())
        self.assertTrue((self.project.root / "runs" / old / "result.json").exists())

    def test_large_opaque_payload_does_not_consume_metadata_byte_budget(self):
        old, free = self.run_record(), self.run_record()
        directory = self.project.root / "runs" / old / "opaque"
        directory.mkdir()
        payload = directory / "output"
        # Sparse: greater than the metadata budget without reading/allocating it.
        with payload.open("wb") as stream:
            stream.truncate(runs.MAX_BYTES + 1)
        self.assertEqual(self.candidates(), {old, free})
        # Both new expiry and committed quarantine retry accept large payloads.
        with mock.patch.object(runs.shutil, "rmtree", side_effect=OSError("interrupted deletion")):
            with self.assertRaisesRegex(OSError, "interrupted deletion"):
                prune(self.project, apply=True)
        self.policy(0)
        prune(self.project, apply=True)
        self.assertFalse(payload.exists())
        self.assertEqual(runs.quarantines(self.project), [])

    def test_payload_depth_is_bounded_before_any_deletion(self):
        old, free = self.run_record(), self.run_record()
        directory = self.project.root / "runs" / old
        for _ in range(runs.MAX_DEPTH + 1):
            directory = directory / "nested"
            directory.mkdir()
        self.assert_limited_without_run_deletion([old, free])

