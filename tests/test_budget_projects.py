"""M9: per-project request budget with an optional shared total. Offline only."""
import json
import os
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path
from support import Fixture
from mizu import fs as fs_module
from mizu.budget import Budget
from mizu.charge_ledger import (
    Charge, DayLedger, MAX_COUNTS_BYTES, charge_line,
)
from mizu.config import MAX_USAGE_POLICY_COUNT, Limits, load
from mizu.errors import ConfigError, Denied, InfraExceeded
from mizu.fs import canonical, safe_read


class PerProjectBudgetTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_derived_reads_accept_an_explicit_day_without_changing_default(self):
        budget = Budget(self.root, 10, shared_daily=20)
        # Admit on a declared day; default-day reads must not see those counters.
        budget.take("d1", day="2099-10-03", project="alpha")
        budget.take("d2", day="2099-10-03", project="beta")
        self.assertEqual(budget.peek("alpha", day="2099-10-03")["used"], 1)
        self.assertEqual(budget.peek("alpha", day="2099-10-03")["shared_used"], 2)
        self.assertEqual(budget.usage("alpha", day="2099-10-03")["used"], 1)
        self.assertEqual(budget.usage("beta", day="2099-10-03")["used"], 1)
        report = budget.audit(day="2099-10-03")
        self.assertEqual(report["day"], "2099-10-03")
        self.assertEqual(report["shared_used"], 2)
        self.assertEqual(report["projects"], {"alpha": 1, "beta": 1})
        # A different declared day is empty; an absent day reports zero, not error.
        self.assertEqual(budget.peek("alpha", day="2099-10-04")["shared_used"], 0)
        self.assertEqual(budget.usage("alpha", day="2099-10-04")["used"], 0)
        self.assertEqual(budget.audit(day="2099-10-04")["shared_used"], 0)
        # Default callers still read today's (absent) counters unchanged.
        self.assertEqual(budget.usage("alpha")["day"], budget._today())
        self.assertEqual(budget.usage("alpha")["shared_used"], 0)
        self.assertEqual(budget.audit()["day"], budget._today())

    def test_derived_reads_reject_a_malformed_day(self):
        budget = Budget(self.root, 10)
        for call in (lambda: budget.peek(day="not-a-day"),
                     lambda: budget.usage(day="2026-13-99"),
                     lambda: budget.audit(day="2026/10/03")):
            with self.assertRaises(ValueError):
                call()

    def test_projects_admit_independently(self):
        budget = Budget(self.root, 1)
        self.assertEqual(budget.take("a1", project="alpha"), 1)
        # Another project is unaffected by alpha's exhaustion.
        self.assertEqual(budget.take("b1", project="beta"), 1)
        with self.assertRaises(InfraExceeded):
            budget.take("a2", project="alpha")
        self.assertEqual(budget.usage("alpha")["used"], 1)
        self.assertEqual(budget.usage("beta")["used"], 1)
        self.assertEqual(budget.usage("alpha")["shared_used"], 2)

    def test_malformed_ledgers_refuse_admission_without_rewriting(self):
        budget = Budget(self.root, 1, shared_daily=1)
        budget.take("first", project="alpha")
        ledger = DayLedger(self.root, budget._today())
        counts_body = ledger.counts_path.read_bytes()
        meta_body = ledger.meta_path.read_bytes()
        log_body = ledger.log_path.read_bytes()
        cases = (
            (ledger.counts_path, canonical({"shared": "damaged", "projects": {}})),
            (ledger.counts_path, canonical({"shared": 1, "projects": {"alpha": 2}})),
            (ledger.counts_path, canonical({"shared": 1, "projects": "damaged"})),
            (ledger.counts_path, canonical({"shared": 1, "projects": {"alpha": 1, "bad": -1}})),
            (ledger.counts_path, b"{damaged\n"),
            (ledger.counts_path, b"x" * (MAX_COUNTS_BYTES + 1)),
            (ledger.meta_path, canonical({"zone": "UTC", "legacy": "not-a-digest"})),
            (ledger.meta_path, b"{damaged\n"),
        )
        for path, body in cases:
            original = counts_body if path == ledger.counts_path else meta_body
            with self.subTest(path=path.name, body=body[:24]):
                path.write_bytes(body)
                report = budget.audit()
                self.assertEqual(report["malformed"], ["record-unreadable"])
                self.assertEqual(budget.peek("alpha")["status"], "unavailable")
                # Corruption is checked even before an idempotent retry.
                for request, project in (("second", "beta"), ("first", "alpha")):
                    with self.assertRaises(InfraExceeded) as caught:
                        budget.take(request, project=project)
                    self.assertEqual(str(caught.exception),
                                     "UTC budget ledger is malformed; inspect data/budget")
                    self.assertEqual(path.read_bytes(), body)
                path.write_bytes(original)
        # A damaged durable log line fails closed without a rewrite either.
        ledger.log_path.write_bytes(log_body + b"damaged line\n")
        with self.assertRaises(InfraExceeded) as caught:
            budget.take("second", project="beta")
        self.assertEqual(str(caught.exception),
                         "UTC budget ledger is malformed; inspect data/budget")
        self.assertEqual(ledger.log_path.read_bytes(), log_body + b"damaged line\n")

    def test_inconsistent_shared_totals_refuse_without_rewriting(self):
        budget = Budget(self.root, 1, shared_daily=1)
        path = self.root / f"{budget._today()}.json"
        cases = [
            ({"projects": {"alpha": ["a"]}}, "requests-key-missing"),
            ({"requests": [], "projects": {"alpha": ["a"]}},
             "requests-shorter-than-project-totals"),
            ({"requests": ["a"], "projects": {"alpha": ["a"], "beta": ["a"]}},
             "requests-shorter-than-project-totals"),
        ]
        for record, reason in cases:
            with self.subTest(record=record):
                body = (json.dumps(record, indent=2) + "\n").encode()
                path.write_bytes(body)
                with self.assertRaisesRegex(InfraExceeded, "budget ledger is malformed"):
                    budget.take("b", project="beta")
                self.assertEqual(budget.audit()["malformed"], [reason])
                self.assertEqual(budget.peek("beta")["status"], "unavailable")
                self.assertEqual(path.read_bytes(), body)

    def test_unnamed_admission_uses_shared_count_and_identity(self):
        budget = Budget(self.root, 1, shared_daily=0)
        day = budget._today()
        legacy = self.root / f"{day}.json"
        legacy_body = b'{"requests":["old"]}'
        legacy.write_bytes(legacy_body)
        ledger = DayLedger(self.root, day)
        with self.assertRaisesRegex(InfraExceeded, "daily model-request budget exhausted"):
            budget.take("new", project="")
        # The legacy file is converted once and retired, never rewritten.
        self.assertFalse(legacy.exists())
        self.assertEqual(budget.audit()["shared_used"], 1)
        self.assertEqual(budget.audit()["projects"], {})
        self.assertEqual(budget.take("old", project=""), 1)
        converted_log = ledger.log_path.read_bytes()
        self.assertFalse(legacy.exists())
        budget = Budget(self.root, 3)
        self.assertEqual(budget.take("a"), 2)
        self.assertEqual(budget.take("b"), 3)
        self.assertEqual([charge.id for charge, _ in ledger.read_from(0)],
                         ["old", "a", "b"])
        self.assertEqual(budget.audit()["projects"], {})
        body = ledger.log_path.read_bytes()
        self.assertEqual(budget.take("a"), 3)
        with self.assertRaisesRegex(InfraExceeded, "daily model-request budget exhausted"):
            budget.take("c")
        self.assertEqual(ledger.log_path.read_bytes(), body)
        self.assertFalse(legacy.exists())
        self.assertEqual(len(converted_log), len(charge_line(Charge("old", "", 0))))

    def test_invalid_json_and_encoding_refuse_without_rewriting(self):
        budget = Budget(self.root, 1)
        day = budget._today()
        path = self.root / f"{day}.json"
        ledger = DayLedger(self.root, day)
        for body in (b'{', b'{"requests":[],"extra":1e9999}',
                     b'{"requests":["\\ud800"],"projects":{}}'):
            with self.subTest(body=body):
                path.write_bytes(body)
                with self.assertRaises(InfraExceeded) as caught:
                    budget.take("new", project="alpha")
                self.assertEqual(str(caught.exception),
                                 "UTC budget ledger is malformed; inspect data/budget")
                self.assertEqual(path.read_bytes(), body)
                self.assertFalse(ledger.log_path.exists())

    def test_null_record_is_not_a_missing_file(self):
        budget = Budget(self.root, 1)
        path = self.root / f"{budget._today()}.json"
        path.write_bytes(b"null\n")
        with self.assertRaisesRegex(InfraExceeded, "budget ledger is malformed"):
            budget.take("first", project="alpha")
        self.assertEqual(path.read_bytes(), b"null\n")
        self.assertEqual(budget.audit()["malformed"], ["record-must-be-object"])

    def test_legacy_record_preserves_aggregate_and_retry_is_idempotent(self):
        budget = Budget(self.root, 1, shared_daily=2)
        day = budget._today()
        legacy = self.root / f"{day}.json"
        legacy.write_bytes(canonical({"requests": ["legacy"]}))
        ledger = DayLedger(self.root, day)
        self.assertEqual(budget.take("first", project="alpha"), 1)
        self.assertEqual(budget.audit()["shared_used"], 2)
        self.assertEqual(budget.audit()["projects"], {"alpha": 1})
        self.assertEqual([charge.id for charge, _ in ledger.read_from(0)],
                         ["legacy", "first"])
        self.assertFalse(legacy.exists())
        log_body = ledger.log_path.read_bytes()
        self.assertEqual(budget.take("first", project="alpha"), 1)
        with self.assertRaisesRegex(InfraExceeded, "budget exhausted for project 'alpha'"):
            budget.take("second", project="alpha")
        with self.assertRaisesRegex(InfraExceeded, "shared budget exhausted"):
            budget.take("second", project="beta")
        self.assertFalse(legacy.exists())
        self.assertEqual(ledger.log_path.read_bytes(), log_body)

    def test_smallest_per_config_limit_does_not_stop_other_project(self):
        # Two configs sharing one data_dir with different daily_requests.
        strict = Budget(self.root, 1)
        roomy = Budget(self.root, 100)
        strict.take("s1", project="strict-proj")
        with self.assertRaises(InfraExceeded):
            strict.take("s2", project="strict-proj")
        self.assertEqual(roomy.take("r1", project="roomy-proj"), 1)

    def test_shared_total_counts_same_request_id_in_each_project(self):
        budget = Budget(self.root, 10, shared_daily=2)
        self.assertEqual(budget.take("request-1", project="alpha"), 1)
        self.assertEqual(budget.take("request-1", project="beta"), 1)
        self.assertEqual(budget.usage()["shared_used"], 2)
        self.assertEqual(budget.usage("alpha")["used"], 1)
        self.assertEqual(budget.usage("beta")["used"], 1)
        ledger = DayLedger(self.root, budget._today())
        body = ledger.log_path.read_bytes()
        self.assertEqual(ledger.counts(), {"shared": 2, "projects": {"alpha": 1, "beta": 1}})
        self.assertEqual(budget.take("request-1", project="alpha"), 1)
        self.assertEqual(ledger.log_path.read_bytes(), body)
        self.assertEqual(budget.take("request-1", project="beta"), 1)
        self.assertEqual(ledger.log_path.read_bytes(), body)
        with self.assertRaisesRegex(InfraExceeded, "shared budget exhausted"):
            budget.take("request-2", project="gamma")
        self.assertEqual(ledger.log_path.read_bytes(), body)

    def test_optional_shared_total_binds_both(self):
        budget = Budget(self.root, 10, shared_daily=2)
        budget.take("a1", project="alpha")
        budget.take("b1", project="beta")
        with self.assertRaises(InfraExceeded) as caught:
            budget.take("a2", project="alpha")
        self.assertIn("shared", str(caught.exception))
        usage = budget.usage("alpha")
        self.assertEqual((usage["used"], usage["limit"]), (1, 10))
        self.assertEqual((usage["shared_used"], usage["shared_limit"]), (2, 2))

    def test_peek_is_bounded_read_only_and_does_not_reap(self):
        budget = Budget(self.root, 5)
        budget.take("one", project="alpha")
        with patch.object(budget, "gc", side_effect=AssertionError("gc called")):
            report = budget.peek("alpha")
        self.assertEqual(report["status"], "current")
        self.assertEqual((report["used"], report["shared_used"]), (1, 1))
        self.assertEqual(budget.peek("beta")["used"], 0)
        ledger = DayLedger(self.root, budget._today())
        ledger.counts_path.write_bytes(canonical({"shared": "bad", "projects": {}}))
        counts_body = ledger.counts_path.read_bytes()
        log_body = ledger.log_path.read_bytes()
        self.assertEqual(budget.peek("alpha")["status"], "unavailable")
        self.assertNotIn("used", budget.peek("alpha"))
        self.assertEqual(ledger.counts_path.read_bytes(), counts_body)
        self.assertEqual(ledger.log_path.read_bytes(), log_body)

    def test_peek_refuses_hardlinked_state_sidecar_before_reading(self):
        budget = Budget(self.root, 5)
        budget.take("one", project="alpha")
        ledger = DayLedger(self.root, budget._today())
        alias = self.root / "sidecar-alias.json"
        try:
            os.link(ledger.counts_path, alias)
        except OSError as exc:
            self.skipTest(f"hard links are unavailable: {exc}")
        self.assertEqual(ledger.counts_path.stat().st_nlink, 2)
        with patch("mizu.budget.safe_read", side_effect=AssertionError("hard link read")):
            self.assertEqual(budget.peek("alpha"),
                             {"status": "unavailable", "project": "alpha"})

    def test_day_state_bound_controls_write_and_peek_only(self):
        default = Budget(self.root, 5)
        self.assertEqual(default.day_file_bytes, 4 * 1024 * 1024)
        day = default._today()
        ledger = DayLedger(self.root, day)
        budget = Budget(self.root, 5, day_file_bytes=1024)
        # One charge and its bounded derived state fit the operator budget.
        self.assertEqual(budget.take("one", day=day, project="alpha"), 1)
        self.assertFalse((self.root / f"{day}.json").exists())
        with patch("mizu.budget.safe_read", wraps=safe_read) as read:
            self.assertEqual(budget.peek("alpha", day=day)["used"], 1)
        read.assert_called_once_with(self.root, f"{day}.counts.json", 1024)
        # A bound smaller than the next append refuses before any write.
        body = ledger.log_path.read_bytes()
        tight = Budget(self.root, 5, day_file_bytes=len(body))
        with self.assertRaisesRegex(InfraExceeded, "Budget day-file exceeds byte bound"):
            tight.take("two", day=day, project="alpha")
        self.assertEqual(ledger.log_path.read_bytes(), body)
        # An idempotent repeat still answers under the tight bound.
        self.assertEqual(tight.take("one", day=day, project="alpha"), 1)
        # Exhaustion keeps its own message even when the byte bound is tight.
        with self.assertRaisesRegex(InfraExceeded,
                                    "^UTC daily model-request budget exhausted for project 'alpha'$"):
            Budget(self.root, 1, day_file_bytes=len(body)).take(
                "three", day=day, project="alpha")
        # A one-byte peek bound cannot read the sidecar; usage still reports.
        with patch("mizu.budget.safe_read", side_effect=AssertionError("oversize read")):
            self.assertEqual(Budget(self.root, 5, day_file_bytes=1).peek("alpha"),
                             {"status": "unavailable", "project": "alpha"})
        self.assertEqual(Budget(self.root, 5, day_file_bytes=1).usage("alpha")["used"], 1)
        # The default bound admits the next request without changing count caps.
        self.assertEqual(default.take("two", day=day, project="alpha"), 2)
        self.assertEqual(budget.usage("alpha", day=day)["used"], 2)

    def test_peek_at_large_bounds_reads_from_file_size_not_limit(self):
        class StreamSpy:
            def __init__(self, stream, sizes):
                self.stream, self.sizes = stream, sizes

            def __enter__(self):
                self.stream.__enter__()
                return self

            def __exit__(self, *args):
                return self.stream.__exit__(*args)

            def __getattr__(self, name):
                return getattr(self.stream, name)

            def read(self, size=-1):
                self.sizes.append(size)
                return self.stream.read(size)

        maxima = (MAX_USAGE_POLICY_COUNT // 2, MAX_USAGE_POLICY_COUNT)
        branches = [("portable", False)]
        if fs_module._platform.HAS_OPENAT and fs_module._platform.HAS_DIR_FD:
            branches.insert(0, ("openat", True))
        original_fdopen = fs_module.os.fdopen
        original_path_open = Path.open

        for maximum in maxima:
            with self.subTest(maximum=maximum):
                budget = Budget(self.root, 5, day_file_bytes=maximum)
                day = budget._today()
                budget.take("one", day=day, project="alpha")
                path = self.root / f"{day}.counts.json"
                expected_read_size = path.stat().st_size + 1
                self.assertLess(expected_read_size, maximum)
                for branch, use_openat in branches:
                    with self.subTest(branch=branch):
                        sizes = []

                        def tracked_fdopen(fd, *args, **kwargs):
                            return StreamSpy(original_fdopen(fd, *args, **kwargs), sizes)

                        def tracked_path_open(target, *args, **kwargs):
                            return StreamSpy(original_path_open(target, *args, **kwargs), sizes)

                        with patch.object(fs_module._platform, "HAS_OPENAT", use_openat), \
                                patch.object(fs_module._platform, "HAS_DIR_FD", use_openat), \
                                patch.object(fs_module.os, "fdopen", side_effect=tracked_fdopen), \
                                patch.object(Path, "open", tracked_path_open):
                            report = budget.peek("alpha", day=day)
                        self.assertEqual(report["status"], "current")
                        self.assertEqual(report["used"], 1)
                        self.assertEqual(sizes[:3], [expected_read_size, 1,
                                                     path.stat().st_size])

    def test_usage_reports_both_and_rejects_bad_names(self):
        budget = Budget(self.root, 5)
        budget.take("a1", project="alpha")
        named = budget.usage("alpha")
        self.assertEqual(named["used"], 1)
        self.assertIn("shared_used", named)
        self.assertIn("shared_limit", named)
        shared = budget.usage()
        self.assertEqual(shared["used"], 1)
        with self.assertRaises(Denied):
            budget.take("x", project="../escape")
        with self.assertRaises(Denied):
            budget.usage("../escape")

    def test_gc_reaps_all_ledger_file_families_for_an_expired_day(self):
        budget = Budget(self.root, 100)
        day = "2000-01-02"
        for suffix in Budget._DAY_SUFFIXES:
            target = self.root / f"{day}{suffix}"
            if suffix == ".ids":
                target.mkdir()
                (target / "key").write_bytes(b"")
            else:
                target.write_bytes(b"x")
        # A current day's ledger files must survive the same call.
        today = budget._today()
        (self.root / f"{today}.charges").write_bytes(b"x")
        # A symlinked id directory must never be traversed or reaped as state.
        outside = self.root / "outside"
        outside.mkdir()
        alias = self.root / "2000-01-03.ids"
        try:
            alias.symlink_to(outside, target_is_directory=True)
        except OSError as exc:
            self.skipTest(f"symlinks are unavailable: {exc}")
        self.assertEqual(budget.gc(), 1)
        for suffix in Budget._DAY_SUFFIXES:
            self.assertFalse((self.root / f"{day}{suffix}").exists(), suffix)
        self.assertTrue((self.root / f"{today}.charges").exists())
        self.assertTrue((self.root / "2000-01-03.ids").is_symlink())
        self.assertTrue(outside.exists())

    def test_gc_zero_retention_reaps_nothing(self):
        budget = Budget(self.root, 100, retention_days=0)
        (self.root / "2000-01-02.charges").write_bytes(b"x")
        (self.root / "2000-01-02.json").write_bytes(b"{}")
        self.assertEqual(budget.gc(), 0)
        self.assertTrue((self.root / "2000-01-02.charges").exists())
        self.assertTrue((self.root / "2000-01-02.json").exists())


    def test_admission_appends_to_the_ledger_without_a_legacy_projection(self):
        budget = Budget(self.root, 25)
        day = budget._today()
        ledger = DayLedger(self.root, day)
        for i in range(9):
            self.assertEqual(budget.take(f"r{i}", day=day, project="alpha"), i + 1)
        self.assertFalse((self.root / f"{day}.json").exists())
        self.assertEqual(ledger.counts(), {"shared": 9, "projects": {"alpha": 9}})
        line = charge_line(Charge("r0", "alpha", 0))
        self.assertEqual(ledger.log_path.stat().st_size, 9 * len(line))
        self.assertEqual(budget.peek("alpha", day=day)["used"], 9)
        self.assertEqual(budget.audit(day=day)["zone"], "UTC")

    def test_peek_is_current_for_an_unconverted_legacy_day(self):
        budget = Budget(self.root, 5)
        day = budget._today()
        legacy = self.root / f"{day}.json"
        body = canonical({"requests": ["old-1", "old-2"],
                          "projects": {"alpha": ["old-1"]}})
        legacy.write_bytes(body)
        ledger = DayLedger(self.root, day)
        with patch.object(budget, "gc", side_effect=AssertionError("gc called")):
            project_report = budget.peek("alpha", day=day)
            shared_report = budget.peek(day=day)
        self.assertEqual(project_report["status"], "current")
        self.assertEqual(project_report["used"], 1)
        self.assertEqual(shared_report["status"], "current")
        self.assertEqual(shared_report["used"], 2)
        self.assertEqual(shared_report["bytes"], len(body))
        self.assertEqual(legacy.read_bytes(), body)
        self.assertFalse(ledger.log_path.exists())
        self.assertFalse(ledger.counts_path.exists())
        self.assertFalse(ledger.meta_path.exists())

    def test_legacy_conversion_runs_once_and_replay_is_idempotent(self):
        budget = Budget(self.root, 5)
        day = budget._today()
        legacy = self.root / f"{day}.json"
        legacy.write_bytes(canonical({"requests": ["old-1", "old-2"],
                                      "projects": {"alpha": ["old-1"]}}))
        ledger = DayLedger(self.root, day)
        self.assertEqual(budget.take("new", day=day, project="alpha"), 2)
        marker = ledger.meta()["legacy"]
        self.assertEqual(len(marker), 64)
        self.assertEqual(ledger.meta()["zone"], "UTC")
        self.assertEqual([charge.id for charge, _ in ledger.read_from(0)],
                         ["old-1", "old-2", "new"])
        self.assertEqual(budget.peek("alpha", day=day)["used"], 2)
        self.assertFalse(legacy.exists())
        legacy_body = ledger.log_path.read_bytes()
        for request, project in (("new", "alpha"), ("old-1", "alpha"), ("old-2", "")):
            self.assertGreater(budget.take(request, day=day, project=project), 0)
        self.assertFalse(legacy.exists())
        self.assertEqual(ledger.log_path.read_bytes(), legacy_body)
        self.assertEqual(ledger.meta()["legacy"], marker)

    def test_conversion_retires_legacy_file_with_exact_counts(self):
        budget = Budget(self.root, 5, shared_daily=0)
        day = budget._today()
        legacy = self.root / f"{day}.json"
        legacy.write_bytes(canonical({"requests": ["old-1", "old-2"],
                                      "projects": {"alpha": ["old-1"]}}))
        ledger = DayLedger(self.root, day)
        self.assertEqual(budget.take("new", day=day, project="alpha"), 2)
        self.assertFalse(legacy.exists())
        self.assertEqual(ledger.meta()["zone"], "UTC")
        self.assertEqual(len(ledger.meta()["legacy"]), 64)
        self.assertEqual(ledger.counts(), {"shared": 3, "projects": {"": 1, "alpha": 2}})
        self.assertEqual([charge.id for charge, _ in ledger.read_from(0)],
                         ["old-1", "old-2", "new"])
        self.assertEqual(budget.peek("alpha", day=day)["used"], 2)
        self.assertEqual(budget.audit(day=day)["shared_used"], 3)

    def test_restart_retires_leftover_legacy_without_double_counting(self):
        budget = Budget(self.root, 5, shared_daily=0)
        day = budget._today()
        legacy = self.root / f"{day}.json"
        legacy_body = canonical({"requests": ["old-1", "old-2"],
                                 "projects": {"alpha": ["old-1"]}})
        legacy.write_bytes(legacy_body)
        ledger = DayLedger(self.root, day)
        self.assertEqual(budget.take("seed", day=day, project="alpha"), 2)
        marker = ledger.meta()["legacy"]
        self.assertFalse(legacy.exists())
        # Simulate a restart between the durable marker and the unlink: the
        # converted file is back on disk although the charges are committed.
        budget = Budget(self.root, 5, shared_daily=0)
        legacy.write_bytes(legacy_body)
        # Read-only paths leave the leftover file; reads ignore it via marker.
        self.assertEqual(budget.peek("alpha", day=day)["used"], 2)
        self.assertEqual(budget.audit(day=day)["shared_used"], 3)
        self.assertTrue(legacy.exists())
        self.assertEqual(budget.take("seed", day=day, project="alpha"), 2)
        self.assertFalse(legacy.exists())
        self.assertEqual(budget.take("next", day=day, project="alpha"), 3)
        self.assertEqual(ledger.meta()["legacy"], marker)
        self.assertEqual(ledger.counts(), {"shared": 4, "projects": {"": 1, "alpha": 3}})
        self.assertEqual([charge.id for charge, _ in ledger.read_from(0)],
                         ["old-1", "old-2", "seed", "next"])

    def test_repeat_of_converted_day_is_a_noop_without_legacy_file(self):
        budget = Budget(self.root, 5, shared_daily=0)
        day = budget._today()
        legacy = self.root / f"{day}.json"
        legacy.write_bytes(canonical({"requests": ["old"],
                                      "projects": {"alpha": ["old"]}}))
        ledger = DayLedger(self.root, day)
        self.assertEqual(budget.take("one", day=day, project="alpha"), 2)
        self.assertFalse(legacy.exists())
        marker, log_body = ledger.meta()["legacy"], ledger.log_path.read_bytes()
        # With the marker durable and the file gone, repeats charge nothing.
        for _ in range(3):
            self.assertEqual(budget.take("one", day=day, project="alpha"), 2)
            self.assertFalse(legacy.exists())
            self.assertEqual(ledger.log_path.read_bytes(), log_body)
            self.assertEqual(ledger.meta()["legacy"], marker)
        self.assertEqual(ledger.counts(), {"shared": 2, "projects": {"alpha": 2}})

    def test_malformed_legacy_stays_put_and_zero_retention_still_retires(self):
        budget = Budget(self.root, 5, retention_days=0)
        day = budget._today()
        legacy = self.root / f"{day}.json"
        ledger = DayLedger(self.root, day)
        legacy.write_bytes(b'{"requests": "not-a-list", "projects": {}}')
        with self.assertRaisesRegex(InfraExceeded, "budget ledger is malformed"):
            budget.take("one", day=day, project="alpha")
        self.assertTrue(legacy.exists())
        self.assertFalse(ledger.meta_path.exists())
        # Retirement is part of conversion, not a retention-day decision.
        legacy.write_bytes(canonical({"requests": ["old"],
                                      "projects": {"alpha": ["old"]}}))
        self.assertEqual(budget.take("one", day=day, project="alpha"), 2)
        self.assertFalse(legacy.exists())
        self.assertEqual(budget.audit(day=day)["shared_used"], 2)
        self.assertEqual(budget.audit(day=day)["projects"], {"alpha": 2})

    def test_recovery_of_an_unindexed_charge_prevents_a_double_charge(self):
        budget = Budget(self.root, 5)
        day = budget._today()
        budget.take("one", day=day, project="alpha")
        ledger = DayLedger(self.root, day)
        with ledger.log_path.open("ab") as stream:
            stream.write(charge_line(Charge("two", "alpha", 1)))
        self.assertEqual(budget.take("two", day=day, project="alpha"), 2)
        self.assertEqual(budget.usage("alpha", day=day)["shared_used"], 2)
        self.assertEqual(len(ledger.read_from(0)), 2)

class BudgetConfigTests(Fixture):
    def test_day_file_default_override_and_ranges(self):
        self.assertEqual(Limits().budget_day_file_bytes, 4 * 1024 * 1024)
        self.assertEqual(self.config.limits.budget_day_file_bytes, 4 * 1024 * 1024)
        original = self.file.read_text()
        setting = "budget_day_file_bytes = 4194304"
        self.assertIn(setting, original)
        self.file.write_text(original.replace(setting, ""))
        self.assertEqual(load(self.file).limits.budget_day_file_bytes, 4 * 1024 * 1024)
        accepted = tuple(map(str, (1, 4194304, 8388608, MAX_USAGE_POLICY_COUNT)))
        for value in (*accepted, "0", "-1", str(MAX_USAGE_POLICY_COUNT + 1),
                      "true", "false", "1.5", '\"1\"', "[]", "{}"):
            with self.subTest(value=value):
                self.file.write_text(original.replace(setting, f"budget_day_file_bytes = {value}"))
                if value in accepted:
                    self.assertEqual(load(self.file).limits.budget_day_file_bytes, int(value))
                else:
                    with self.assertRaisesRegex(ConfigError, "limits.budget_day_file_bytes"):
                        load(self.file)

    def test_explain_peek_uses_configured_day_file_bound(self):
        from mizu.explain import _budget
        Budget(self.config.data / "budget", 5).take("one", project="sample")
        self.assertEqual(_budget(self.config, "sample")["status"], "current")
        self.file.write_text(self.file.read_text().replace(
            "budget_day_file_bytes = 4194304", "budget_day_file_bytes = 1"))
        report = _budget(load(self.file), "sample")
        self.assertEqual(report, {"status": "unavailable", "scope": "project", "counters": None})

    def test_shared_total_is_optional_and_bounded(self):
        self.assertEqual(self.config.limits.shared_daily_requests, 0)
        self.file.write_text(self.file.read_text().replace(
            "shared_daily_requests = 0", "shared_daily_requests = 50"))
        self.assertEqual(load(self.file).limits.shared_daily_requests, 50)
        self.file.write_text(self.file.read_text().replace(
            "shared_daily_requests = 50", "shared_daily_requests = 100001"))
        with self.assertRaises(ConfigError):
            load(self.file)

    def test_cli_budget_and_status_report_both(self):
        from mizu.cli import execute, parser
        self.config.data.joinpath("budget").mkdir(parents=True, exist_ok=True)
        Budget(self.config.data / "budget",
               self.config.limits.daily_requests,
               self.config.limits.retention_days,
               self.config.limits.shared_daily_requests).take(
                   "run:1", project="sample")
        args = parser().parse_args(["--config", str(self.file), "budget", "sample"])
        report = execute(args)
        self.assertEqual(report["project"], "sample")
        self.assertEqual(report["used"], 1)
        self.assertIn("shared_used", report)
        status = self.project.status()
        self.assertIn("shared_used_requests", status["budget"])
        self.assertIn("shared_limit_requests", status["budget"])
        self.assertEqual(status["budget"]["used_requests"], 1)


class RetentionBoundaryTests(unittest.TestCase):
    """Routine reaping belongs to the first write of a budget day."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    @staticmethod
    def _expired_state(root, day="2000-01-02"):
        paths = [root / f"{day}{suffix}" for suffix in Budget._DAY_SUFFIXES]
        for path in paths:
            if path.name.endswith(".ids"):
                path.mkdir()
                (path / "key").write_bytes(b"x")
            else:
                path.write_bytes(b"x")
        return paths

    def test_repeated_same_day_admissions_do_not_reap(self):
        budget = Budget(self.root, 100)
        day = budget._today()
        budget.take("seed", day=day, project="alpha")
        stale = self._expired_state(self.root)
        with patch.object(budget, "gc", side_effect=AssertionError("same-day reap")):
            for index in range(25):
                self.assertEqual(budget.take(f"r{index}", day=day, project="alpha"), index + 2)
        self.assertEqual(DayLedger(self.root, day).counts(),
                         {"shared": 26, "projects": {"alpha": 26}})
        for path in stale:
            self.assertTrue(path.exists(), path.name)

    def test_new_day_write_reaps_once_and_later_charges_leave_expired_state(self):
        budget = Budget(self.root, 100)
        budget.take("seed", day=budget._today(), project="alpha")
        stale = self._expired_state(self.root)
        new_day = "2099-10-03"
        with patch.object(budget, "gc", wraps=budget.gc) as reap:
            self.assertEqual(budget.take("next", day=new_day, project="alpha"), 1)
        self.assertEqual(reap.call_count, 1)
        for path in stale:
            self.assertFalse(path.exists(), path.name)
        self.assertTrue(DayLedger(self.root, new_day).meta_path.exists())
        later = self._expired_state(self.root, "2000-01-05")
        with patch.object(budget, "gc", side_effect=AssertionError("reap after boundary")):
            self.assertEqual(budget.take("again", day=new_day, project="alpha"), 2)
        for path in later:
            self.assertTrue(path.exists(), path.name)

    def test_idempotent_repeat_is_unchanged_and_does_not_reap(self):
        budget = Budget(self.root, 100)
        day = "2099-10-04"
        self.assertEqual(budget.take("r1", day=day, project="alpha"), 1)
        ledger = DayLedger(self.root, day)
        body = ledger.log_path.read_bytes()
        stale = self._expired_state(self.root)
        with patch.object(budget, "gc", side_effect=AssertionError("repeat reap")):
            self.assertEqual(budget.take("r1", day=day, project="alpha"), 1)
        self.assertEqual(ledger.log_path.read_bytes(), body)
        self.assertEqual(ledger.counts(), {"shared": 1, "projects": {"alpha": 1}})
        for path in stale:
            self.assertTrue(path.exists(), path.name)

    def test_zero_retention_reaps_nothing_at_the_day_boundary(self):
        budget = Budget(self.root, 100, retention_days=0)
        budget.take("seed", day="2099-10-05", project="alpha")
        stale = self._expired_state(self.root)
        budget.take("next", day="2099-10-06", project="alpha")
        for path in stale:
            self.assertTrue(path.exists(), path.name)
