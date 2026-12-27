"""M11: run-evidence retention keeps bulky logs bounded. Offline only."""
import dataclasses
import gzip
import os
import time
import unittest
from pathlib import Path
from unittest import mock

from support import Fixture
from mizu import storage_runs
from mizu.errors import Denied
from mizu.fs import write_json
from mizu.storage import prune
from mizu.usage import summarize


def _touch(path: Path, days_old: float):
    stamp = time.time() - days_old * 86400
    os.utime(path, (stamp, stamp))


class RunRetentionTests(Fixture):
    def _run_with_logs(self, name: str, days_old: float, body: bytes = b'{"type":"x"}\n'):
        run = self.project.root / "runs" / name
        run.mkdir(parents=True, exist_ok=True)
        write_json(run / "result.json", {
            "finished_at": "2026-10-03T00:00:00+00:00", "role": "worker",
            "model": {"engine": "pi", "provider": "p", "model": "m",
                      "requests": 1, "usage_known": True,
                      "usage_observations": [{"provider": "p", "model": "m",
                                              "usage": {"input_tokens": 1, "output_tokens": 2}}]},
        })
        write_json(run / "started.json", {"started_at": "2026-10-03T00:00:00+00:00"})
        write_json(run / "selection.json", {"profile": "primary"})
        events = run / "pi-events.jsonl"
        events.write_bytes(body)
        diag = run / "diagnostics.txt"
        diag.write_bytes(b"diagnostics")
        dispatch = run / "dispatch-attempts.json"
        write_json(dispatch, {"schema": 2, "attempts": [], "dropped_attempts": 0})
        _touch(events, days_old)
        _touch(diag, days_old)
        _touch(dispatch, days_old)
        # Keep records fresh so only logs age out.
        now = time.time()
        for keep in ("result.json", "started.json", "selection.json"):
            os.utime(run / keep, (now, now))
        return run

    def test_truncation_marker_rides_with_its_stream(self):
        self.project.set_control(paused=True)
        mid = self._run_with_logs("mid", 10)
        old = self._run_with_logs("old", 40)
        for run in (mid, old):
            marker = run / "pi-events-truncated.json"
            marker.write_bytes(b'{"truncated":true}\n')
            _touch(marker, 10 if run == mid else 40)
        dry = prune(self.project, apply=False)
        self.assertIn("runs/mid/pi-events-truncated.json", dry["event_logs_compressed"])
        self.assertIn("runs/old/pi-events-truncated.json", dry["event_logs_removed"])
        applied = prune(self.project, apply=True)
        self.assertTrue((mid / "pi-events-truncated.json.gz").exists())
        self.assertFalse((old / "pi-events-truncated.json").exists())
        self.assertFalse((old / "pi-events-truncated.json.gz").exists())
        self.assertEqual(applied["applied"], True)

    def test_recent_logs_kept_old_compressed_older_dropped(self):
        self.project.set_control(paused=True)
        recent = self._run_with_logs("recent", 1)
        mid = self._run_with_logs("mid", 10)
        old = self._run_with_logs("old", 40)
        dry = prune(self.project, apply=False)
        self.assertEqual(dry["applied"], False)
        self.assertIn("runs/mid/pi-events.jsonl", dry["event_logs_compressed"])
        self.assertIn("runs/old/pi-events.jsonl", dry["event_logs_removed"])
        self.assertIn("runs/mid/dispatch-attempts.json", dry["event_logs_compressed"])
        self.assertIn("runs/old/dispatch-attempts.json", dry["event_logs_removed"])
        self.assertNotIn("runs/recent/pi-events.jsonl", dry["event_logs_compressed"] + dry["event_logs_removed"])
        # Dry run changes nothing.
        self.assertTrue((mid / "pi-events.jsonl").exists())
        applied = prune(self.project, apply=True)
        self.assertTrue((recent / "pi-events.jsonl").exists())
        self.assertFalse((mid / "pi-events.jsonl").exists())
        self.assertTrue((mid / "pi-events.jsonl.gz").exists())
        self.assertTrue((mid / "dispatch-attempts.json.gz").exists())
        self.assertEqual(gzip.open(mid / "pi-events.jsonl.gz", "rb").read(), b'{"type":"x"}\n')
        self.assertFalse((old / "pi-events.jsonl").exists())
        self.assertFalse((old / "pi-events.jsonl.gz").exists())
        self.assertFalse((old / "diagnostics.txt").exists())
        self.assertFalse((old / "dispatch-attempts.json").exists())
        self.assertFalse((old / "dispatch-attempts.json.gz").exists())
        # Records survive every stage.
        for run in (recent, mid, old):
            for keep in ("result.json", "started.json", "selection.json"):
                self.assertTrue((run / keep).is_file(), keep)
        self.assertIn("audit", applied)
        facts = summarize(self.project)
        self.assertEqual(facts["totals"]["runs"], 3)
        self.assertEqual(facts["totals"]["requests"], 3)

    def test_incomplete_run_plan_still_cleans_disposable_logs(self):
        self.project.set_control(paused=True)
        old = self._run_with_logs("old", 40)
        incomplete = {"complete": False, "days": 31, "components": [], "limited": True,
                      "reason": "Run-reference entry bound exceeded"}
        with mock.patch.object(storage_runs, "plan", return_value=incomplete):
            applied = prune(self.project, apply=True)
        self.assertFalse(applied["run_retention"]["complete"])
        self.assertEqual(applied["run_retention"]["reason"],
                         "Run-reference entry bound exceeded")
        # Run removal stays refused: the run and its records survive.
        self.assertTrue((old / "result.json").is_file())
        self.assertTrue((old / "started.json").is_file())
        # Reference-independent cleanup still happens for aged logs.
        self.assertFalse((old / "pi-events.jsonl").exists())
        self.assertFalse((old / "pi-events.jsonl.gz").exists())

    def test_changed_run_records_invalidate_carried_facts(self):
        self.project.set_control(paused=True)
        self._run_with_logs("run0", 1)
        self.assertTrue(prune(self.project, apply=True)["run_retention"]["complete"])
        run = self.project.root / "runs" / "run0"
        (run / "children").mkdir()
        write_json(run / "children" / "one.json", {"answers": [{"run": "0" * 32}]})
        with self.assertRaises(Denied):
            prune(self.project, apply=True)
        (run / "children" / "one.json").unlink()
        self.assertTrue(prune(self.project, apply=True)["run_retention"]["complete"])

    def test_capacity_bound_converges_across_passes(self):
        self.project.set_control(paused=True)
        pinned = self._run_with_logs("a" * 32, 1)
        write_json(self.project.root / "active" / "worker.json", {"run": pinned.name})
        for index in range(6):
            self._run_with_logs(f"run{index}", 1)
        # A pass may carry only a few uncached runs; the run listing itself is never capped.
        self.project.config = dataclasses.replace(
            self.project.config,
            limits=dataclasses.replace(self.project.config.limits, run_retention_scan_runs=2))
        journal = self.project.root / "maintenance/run-retention/runs"
        first = prune(self.project, apply=True)
        self.assertFalse(first["run_retention"]["complete"])
        self.assertTrue(first["run_retention"]["limited"])
        self.assertEqual(first["run_retention"]["progress"]["carried"], 2)
        self.assertTrue(journal.is_dir())
        # One corrupt entry drops itself only; later passes rebuild it.
        next(iter(journal.iterdir())).write_text("{")
        result, passes = first, 0
        for _ in range(20):
            result = prune(self.project, apply=True)
            passes += 1
            if result["run_retention"]["complete"]:
                break
        self.assertTrue(result["run_retention"]["complete"], result["run_retention"])
        self.assertGreater(passes, 1)
        # Rebuild the graph from each carried entry once without rereading source records.
        journal_reads = []
        get = storage_runs.Journal.get

        def count_get(journal, run):
            journal_reads.append(run)
            return get(journal, run)

        with mock.patch.object(storage_runs.Journal, "get", count_get), \
                mock.patch.object(storage_runs, "_run_facts",
                                  side_effect=AssertionError("reread")):
            again = prune(self.project, apply=True)
        self.assertTrue(again["run_retention"]["complete"])
        self.assertEqual(len(journal_reads), again["run_retention"]["runs_seen"])
        self.assertEqual(len(set(journal_reads)), len(journal_reads))

    def test_compressed_copy_keeps_mtime_so_drop_clock_does_not_restart(self):
        self.project.set_control(paused=True)
        run = self._run_with_logs("mid2", 10)
        raw_mtime = run.joinpath("pi-events.jsonl").stat().st_mtime
        prune(self.project, apply=True)
        gz = run / "pi-events.jsonl.gz"
        self.assertTrue(gz.exists())
        self.assertAlmostEqual(gz.stat().st_mtime, raw_mtime, delta=2)

    def test_event_log_compression_preserves_conflicts_and_recovers_exact_duplicate(self):
        self.project.set_control(paused=True)
        run = self._run_with_logs("conflict", 10)
        raw = run / "pi-events.jsonl"
        target = run / "pi-events.jsonl.gz"
        mtime = raw.stat().st_mtime_ns
        for sibling in (b"preserved", gzip.compress(b"different")):
            target.write_bytes(sibling)
            os.utime(target, ns=(mtime, mtime))
            with self.assertRaisesRegex(Denied, "Conflicting"):
                prune(self.project, apply=True)
            self.assertEqual(target.read_bytes(), sibling)
            self.assertTrue(raw.exists())

        target.write_bytes(gzip.compress(raw.read_bytes()))
        _touch(target, 40)
        with self.assertRaises(Denied):
            prune(self.project, apply=True)
        self.assertTrue(raw.exists())
        os.utime(target, ns=(mtime, mtime))
        prune(self.project, apply=True)
        self.assertFalse(raw.exists())
        self.assertEqual(gzip.open(target, "rb").read(), b'{"type":"x"}\n')

        stale_run = self._run_with_logs("stale-temp", 10)
        stale = stale_run / ".new-event-log.gz"
        stale.write_bytes(b"partial")
        prune(self.project, apply=True)
        self.assertFalse(stale.exists())
        self.assertTrue((stale_run / "pi-events.jsonl.gz").exists())

    def test_zero_disables_each_stage(self):
        self.project.set_control(paused=True)
        run = self._run_with_logs("old2", 40)
        text = self.file.read_text()
        text = text.replace("event_log_compress_days = 7", "event_log_compress_days = 0")
        text = text.replace("event_log_retention_days = 31", "event_log_retention_days = 0")
        self.file.write_text(text)
        from mizu.config import load
        from mizu.project import Project
        project = Project(load(self.file), "sample")
        project.set_control(paused=True)
        dry = prune(project, apply=False)
        self.assertEqual(dry["event_logs_compressed"], [])
        self.assertEqual(dry["event_logs_removed"], [])
        self.assertTrue((run / "pi-events.jsonl").exists())


if __name__ == "__main__":
    unittest.main()
