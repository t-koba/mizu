import dataclasses
import hashlib
import json
from pathlib import Path
from unittest.mock import patch
from support import Fixture
from mizu.cli import execute, parser
from mizu.config import DispatchEvidence, Usage, load
from mizu.fs import mkdir, write_json
from mizu import usage
from mizu.usage import attempt_usage, normalize, summarize


class UsageTests(Fixture):
    def write_run(self, name, *, finished_at, provider="acme", model="m1",
                  requests=1, usage=None, status="completed", role="worker"):
        usage_values = usage if usage is not None else []
        observations = [{"provider": provider, "model": model, "usage": item}
                        for item in usage_values]
        run_dir = self.project.root / "runs" / name
        mkdir(run_dir)
        write_json(run_dir / "started.json", {"run": name, "role": role, "started_at": finished_at})
        write_json(run_dir / "result.json", {"run": name, "role": role, "status": status,
                                             "finished_at": finished_at, "finish": {},
                                             "model": {"profile": "primary", "provider": provider,
                                                       "model": model, "requests": requests,
                                                       "usage": usage_values,
                                                       "usage_observations": observations},
                                             "snapshot": "x"})

    def test_configured_summary_bounds_preserve_totals_and_order(self):
        import os
        for n in range(3):
            self.write_run(f"run-{n}", finished_at=f"2026-09-01T0{n}:00:00+00:00",
                           usage=[{"input_tokens": n + 1, "output_tokens": -1, "z": 1, "a": 2}])
            os.utime(self.project.root / "runs" / f"run-{n}", (1000 + n, 1000 + n))
        default = summarize(self.project)
        self.file.write_text(self.file.read_text() +
                             '\n[usage]\nruns_scanned = 2\nrecent_entries = 1\nunknown_keys = 1\n')
        self.project.config = load(self.file)
        facts = summarize(self.project)
        self.assertEqual(set(facts), set(default))
        self.assertEqual(facts["scanned_records"], 2)
        self.assertEqual(facts["totals"]["input_tokens"], 5)
        self.assertEqual(facts["totals"]["runs"], 2)
        self.assertEqual([e["run"] for e in facts["recent_entries"]], ["run-2"])
        self.assertEqual(facts["groups"][0]["unrecognized_keys"], ["a"])
        self.assertTrue(facts["truncated"])
        self.assertTrue(facts["entries_truncated"])
        self.project.config = dataclasses.replace(self.project.config,
                                                  usage=Usage(runs_scanned=3, recent_entries=6, unknown_keys=0))
        exact = summarize(self.project)
        self.assertFalse(exact["truncated"])
        self.assertFalse(exact["entries_truncated"])
        self.assertEqual(exact["groups"][0]["unrecognized_keys"], [])
        self.assertEqual(exact["totals"], default["totals"])
        self.assertEqual(exact["unknown_shapes"], default["unknown_shapes"])

    def test_run_detail_window_can_exceed_old_default(self):
        self.project.config = dataclasses.replace(self.config, usage=Usage(
            runs_scanned=5001, cache_affinity_runs=0))
        # Virtual empty runs exercise directory selection and detail probes without
        # creating thousands of directories or parsing thousands of report files.
        candidates = [self.project.root / "runs" / f"virtual-{n:05d}" for n in range(5002)]
        with patch.object(Path, "glob", return_value=iter(candidates)), \
                patch.object(Path, "is_dir", return_value=True), \
                patch.object(Path, "is_symlink", return_value=False), \
                patch.object(Path, "is_file", autospec=True, return_value=False) as details, \
                patch("mizu.usage._mtime", return_value=0) as mtime:
            facts = summarize(self.project)
        self.assertEqual(mtime.call_count, 5002)  # Selection enumerates all runs.
        probed = [call.args[0] for call in details.call_args_list]
        self.assertEqual(probed, [run / name for run in reversed(candidates[1:])
                                  for name in ("result.json", "consultation.json", "error.json")])
        self.assertTrue(facts["truncated"])
        self.assertEqual(facts["scanned_records"], 0)  # No detail files exist.

    def test_unknown_key_helper_defaults_and_zero(self):
        entry = {"input_tokens": 1, **{f"key-{n:02d}": n for n in range(25)}}
        for helper in (lambda **kw: normalize(entry, **kw),
                       lambda **kw: attempt_usage([entry], "unknown", **kw)):
            self.assertEqual(len(helper()["unrecognized_keys"]), 20)
            self.assertEqual(helper(unknown_keys=1)["unrecognized_keys"], ["key-00"])
            self.assertEqual(helper(unknown_keys=0)["unrecognized_keys"], [])

    def test_groups_sum_by_day_but_entries_keep_timestamps(self):
        # Same day, same model, different hours: one rate group, but the
        # per-run timestamps survive so time-of-day rates stay computable.
        self.write_run("a" * 32, finished_at="2026-09-01T02:00:00+00:00",
                       usage=[{"input_tokens": 100, "output_tokens": 10}])
        self.write_run("b" * 32, finished_at="2026-09-01T14:00:00+00:00",
                       usage=[{"input_tokens": 200, "output_tokens": 20}])
        facts = summarize(self.project)
        self.assertEqual(len(facts["groups"]), 2)
        group = next(g for g in facts["groups"] if g["provider"] == "acme")
        self.assertEqual((group["input_tokens"], group["output_tokens"]), (300, 30))
        self.assertEqual(facts["totals"]["input_tokens"], 300)
        hours = sorted(e["finished_at"][11:13] for e in facts["recent_entries"]
                       if e["provider"] == "acme")
        self.assertEqual(hours, ["02", "14"])
        self.assertFalse(facts["truncated"])
        self.assertFalse(facts["entries_truncated"])

    def test_normalizes_shapes_and_surfaces_unknown(self):
        self.assertEqual(normalize({"inputTokens": 5, "outputTokens": 7}, "claude")["input_tokens"], 5)
        self.write_run("c" * 32, finished_at="2026-09-02T00:00:00+00:00",
                       usage=[{"input_tokens": 5, "output_tokens": 7},
                              {"input_tokens": 1, "cache_read_tokens": 50},
                              "garbage"])
        facts = summarize(self.project)
        group = facts["groups"][0]
        self.assertEqual(group["input_tokens"], 6)
        self.assertEqual(group["output_tokens"], 7)
        self.assertEqual(group["other_tokens"], 0)
        self.assertEqual(group["cache_read_tokens"], 50)
        self.assertEqual(group["unknown_shapes"], 1)
        self.assertEqual(facts["unknown_shapes"], 1)

    def test_skips_incomplete_and_malformed_without_raising(self):
        self.write_run("d" * 32, finished_at="2026-09-03T00:00:00+00:00", status="interrupted")
        self.write_run("e" * 32, finished_at="2026-09-03T00:00:00+00:00",
                       usage=[{"input_tokens": 9, "output_tokens": 1}])
        run_dir = self.project.root / "runs" / ("f" * 32)
        mkdir(run_dir)
        (run_dir / "result.json").write_text("{broken")
        facts = summarize(self.project)
        self.assertEqual(facts["totals"]["input_tokens"], 9)
        self.assertEqual(facts["scanned_records"], 2)

    def test_parent_consultation_cannot_duplicate_child_usage(self):
        run_dir = self.project.root / "runs" / ("g" * 32)
        mkdir(run_dir)
        usage_value = {"input_tokens": 3, "output_tokens": 4}
        model = {"provider": "acme", "model": "m2", "requests": 2,
                 "usage": [usage_value], "usage_observations": [
                     {"provider": "acme", "model": "m2", "usage": usage_value}]}
        write_json(run_dir / "consultation.json", {"request": "q", "answers": [{"run": "child", "model": model}]})
        child = self.project.root / "runs" / "child"
        mkdir(child)
        write_json(child / "consultation.json", {"run": "child", "parent_run": run_dir.name,
                   "role": "consult", "status": "completed", "finished_at": "2026-10-03T00:00:00+00:00", "model": model})
        facts = summarize(self.project)
        self.assertEqual(facts["totals"]["input_tokens"], 3)
        self.assertEqual(facts["totals"]["runs"], 1)
        self.assertEqual(facts["groups"][0]["model"], "m2")

    def test_raw_records_untouched(self):
        self.write_run("h" * 32, finished_at="2026-09-04T00:00:00+00:00",
                       usage=[{"input_tokens": 1, "output_tokens": 1}])
        target = self.project.root / "runs" / ("h" * 32) / "result.json"
        before = hashlib.sha256(target.read_bytes()).hexdigest()
        summarize(self.project)
        self.assertEqual(hashlib.sha256(target.read_bytes()).hexdigest(), before)

    def test_cli_usage(self):
        self.write_run("i" * 32, finished_at="2026-09-05T00:00:00+00:00",
                       usage=[{"input_tokens": 11, "output_tokens": 2}])
        args = parser().parse_args(["--config", str(self.file), "usage", "sample"])
        result = execute(args)
        self.assertEqual(result["totals"]["input_tokens"], 11)
        self.assertIn("Not a bill", result["note"])

    def test_usage_entries_keep_timestamps(self):
        self.write_run("j" * 32, finished_at="2026-09-06T22:30:00+00:00",
                       usage=[{"input_tokens": 4, "output_tokens": 1}])
        facts = summarize(self.project)
        self.assertEqual(facts["totals"]["input_tokens"], 4)
        self.assertEqual(facts["recent_entries"][0]["finished_at"],
                         "2026-09-06T22:30:00+00:00")

    def test_day_buckets_follow_configured_timezone(self):
        # 15:00 UTC is the next local day in +09:00 zones, so UTC and
        # zone-configured buckets must disagree by one day here.
        import dataclasses
        try:
            config = dataclasses.replace(self.config, timezone="Asia/Tokyo")
            from mizu.config import resolve_timezone
            resolve_timezone("Asia/Tokyo")
        except Exception as exc:
            self.skipTest(f"tz database unavailable: {exc}")
        from mizu.project import Project
        project = Project(config, "sample")
        run_dir = project.root / "runs" / ("t" * 32)
        from mizu.fs import mkdir, write_json
        mkdir(run_dir)
        write_json(run_dir / "started.json", {"run": "t" * 32, "role": "worker",
                                              "started_at": "2026-09-01T15:00:00+00:00"})
        write_json(run_dir / "result.json", {"run": "t" * 32, "role": "worker", "status": "completed",
                                             "finished_at": "2026-09-01T15:00:00+00:00", "finish": {},
                                             "model": {"profile": "primary", "provider": "acme",
                                                       "model": "m1", "requests": 1,
                                                       "usage": [{"input_tokens": 1}],
                                                       "usage_observations": [{"provider": "acme",
                                                           "model": "m1", "usage": {"input_tokens": 1}}]},
                                             "snapshot": "x"})
        self.assertEqual(summarize(self.project)["groups"][0]["day"], "2026-09-01")
        self.assertEqual(summarize(project)["groups"][0]["day"], "2026-09-02")
class CacheAffinityTests(Fixture):
    KEY = "ab" * 32

    def write_usage_run(self, name, **kwargs):
        run_dir = self.project.root / "runs" / name
        mkdir(run_dir)
        finished = kwargs.pop("finished_at", "2026-09-10T00:00:00+00:00")
        write_json(run_dir / "started.json", {"run": name, "role": "worker", "started_at": finished})
        write_json(run_dir / "result.json", {"run": name, "role": "worker", "status": "completed",
                                             "finished_at": finished, "finish": {},
                                             "model": {"profile": "primary", "provider": "acme",
                                                       "model": "m1", "requests": 1, "usage": []},
                                             "snapshot": "x"})
        return run_dir

    def attempt(self, index, *, key=KEY, generation=3, mode="full",
                status="partial", input_tokens=100, cache_read=25, cache_write=0,
                role="worker", engine="pi", extra_session=None, extra=None):
        session = {"key": key, "generation": generation, "prompt_mode": mode,
                   "rotation": None, "unknown_reason": None}
        if extra_session:
            session.update(extra_session)
        record = {"execution_attempt": index, "run": "r", "role": role,
                  "engine": engine, "started_at": "2026-09-10T00:00:00+00:00",
                  "ended_at": "2026-09-10T00:01:00+00:00", "status": "returned",
                  "session": session, "dispatch_ordinal": None, "dispatch_sequence_id": None,
                  "usage": {"input_tokens": input_tokens, "cache_read_tokens": cache_read,
                            "cache_write_tokens": cache_write, "status": status}}
        if extra:
            record.update(extra)
        return record

    def test_share_math(self):
        from mizu.usage import cache_read_share, prompt_input_tokens
        self.assertEqual(cache_read_share(100, 25), 0.25)
        self.assertEqual(cache_read_share(8, 8), 1.0)
        self.assertIsNone(cache_read_share(0, 0))
        self.assertIsNone(cache_read_share(10, 20))
        self.assertIsNone(cache_read_share(None, 5))
        self.assertIsNone(cache_read_share(10.0, 2))
        self.assertIsNone(cache_read_share(True, 1))
        self.assertEqual(prompt_input_tokens("pi", 5, 90, 5), 100)
        self.assertEqual(prompt_input_tokens("pi-durable", 5, 90, 5), 100)
        self.assertEqual(prompt_input_tokens("claude", 5, 90, 5), 100)
        self.assertEqual(prompt_input_tokens("codex", 100, 90, None), 100)
        self.assertEqual(prompt_input_tokens("codex", 100, None, None), 100)
        self.assertEqual(prompt_input_tokens("codex", 100, -1, None), 100)
        self.assertIsNone(prompt_input_tokens("codex", True, None, None))
        self.assertIsNone(prompt_input_tokens("pi", 5, 90, None))
        self.assertIsNone(prompt_input_tokens("unknown", 100, 25, 0))
        self.assertIsNone(prompt_input_tokens("pi", 2**63 - 1, 1, 0))
        run_dir = self.write_usage_run("a" * 32)
        write_json(run_dir / "dispatch-attempts.json",
                   {"schema": 2, "dropped_attempts": 0, "attempts": [
                       self.attempt(0, input_tokens=75, cache_read=25),
                       self.attempt(1, input_tokens=0, cache_read=0),
                       self.attempt(2, input_tokens=10, cache_read=20, cache_write=5),
                       self.attempt(3, input_tokens=10, cache_read=20, cache_write=None,
                                    engine="codex"),
                       self.attempt(4, input_tokens=100, cache_read=25, engine="custom"),
                       self.attempt(5, input_tokens=10, cache_read=None, cache_write=None,
                                    engine="codex"),
                       self.attempt(6, input_tokens=10, cache_read=-1, cache_write=None,
                                    engine="codex") ]})
        facts = summarize(self.project)
        rows = {r["execution_attempt"]: r for r in facts["cache_affinity"]["attempts"]}
        self.assertEqual(rows[0]["prompt_input_tokens"], 100)
        self.assertEqual(rows[0]["cache_read_share_of_input"], 0.25)
        self.assertIsNone(rows[1]["cache_read_share_of_input"])
        self.assertEqual(rows[2]["prompt_input_tokens"], 35)
        self.assertEqual(rows[2]["cache_read_share_of_input"], 20 / 35)
        self.assertEqual(rows[3]["prompt_input_tokens"], 10)
        self.assertIsNone(rows[3]["cache_read_share_of_input"])
        self.assertIsNone(rows[4]["prompt_input_tokens"])
        self.assertIsNone(rows[4]["cache_read_share_of_input"])
        self.assertEqual(rows[5]["prompt_input_tokens"], 10)
        self.assertIsNone(rows[5]["cache_read_tokens"])
        self.assertIsNone(rows[5]["cache_read_share_of_input"])
        self.assertEqual(rows[6]["prompt_input_tokens"], 10)
        self.assertIsNone(rows[6]["cache_read_tokens"])
        self.assertIsNone(rows[6]["cache_read_share_of_input"])

    def test_invalid_and_unknown_identity(self):
        run_dir = self.write_usage_run("b" * 32)
        valid = self.attempt(0)
        bad_key = self.attempt(1, key="AB" * 32)
        bad_gen = self.attempt(2, generation=-1)
        unknown = self.attempt(3, key=None, generation=None, mode=None)
        unknown["session"] = {"key": None, "generation": None, "prompt_mode": None,
                              "rotation": None, "unknown_reason": "driver_session_unobserved"}
        leaky = self.attempt(4, extra_session={"session_id": "native-123", "provider_session": "s-1"})
        write_json(run_dir / "dispatch-attempts.json",
                   {"schema": 2, "dropped_attempts": 0,
                    "attempts": [valid, bad_key, bad_gen, unknown, leaky]})
        facts = summarize(self.project)
        rows = {r["execution_attempt"]: r for r in facts["cache_affinity"]["attempts"]}
        self.assertEqual((rows[0]["session_key"], rows[0]["session_generation"], rows[0]["prompt_mode"]),
                         (self.KEY, 3, "full"))
        for index in (1, 2, 3):
            self.assertIsNone(rows[index]["session_key"])
            self.assertIsNone(rows[index]["session_generation"])
            self.assertIsNone(rows[index]["prompt_mode"])
        self.assertEqual(rows[4]["session_key"], self.KEY)
        for row in rows.values():
            self.assertNotIn("session_id", row)
            self.assertNotIn("provider_session", row)
            self.assertNotIn("unknown_reason", row)
            self.assertNotIn("rotation", row)
        self.assertEqual(set(rows[0]),
                         {"run", "role", "execution_attempt", "started_at", "ended_at", "engine",
                          "profile", "provider", "model", "model_attribution_unknown",
                          "session_key", "session_generation", "prompt_mode", "usage_status",
                          "input_tokens", "cache_read_tokens", "cache_write_tokens",
                          "prompt_input_tokens", "cache_read_share_of_input"})
        for row in rows.values():
            self.assertIsNone(row["profile"])
            self.assertIsNone(row["provider"])
            self.assertIsNone(row["model"])
            self.assertTrue(row["model_attribution_unknown"])

    def test_profile_and_single_model_attribution(self):
        run_dir = self.write_usage_run("q" * 32)
        known = self.attempt(0, extra={"profile": "primary",
                                       "models": [{"provider": "acme", "model": "m1"}],
                                       "models_unknown": False, "models_truncated": False})
        missing = self.attempt(1)
        bad_profile = self.attempt(2, extra={"profile": "",
                                             "models": [{"provider": "acme", "model": "m1"}],
                                             "models_unknown": False, "models_truncated": False})
        long_profile = self.attempt(3, extra={"profile": "p" * 257,
                                              "models": [{"provider": "acme", "model": "m1"}],
                                              "models_unknown": False, "models_truncated": False})
        malformed_pair = self.attempt(4, extra={"profile": "primary",
                                                "models": [{"provider": "", "model": "m1"}],
                                                "models_unknown": False, "models_truncated": False})
        long_model = self.attempt(5, extra={"profile": "primary",
                                            "models": [{"provider": "acme", "model": "m" * 257}],
                                            "models_unknown": False, "models_truncated": False})
        multiple = self.attempt(6, extra={"profile": "primary",
                                          "models": [{"provider": "acme", "model": "m1"},
                                                     {"provider": "acme", "model": "m2"}],
                                          "models_unknown": False, "models_truncated": False})
        unknown = self.attempt(7, extra={"profile": "primary",
                                         "models": [{"provider": "acme", "model": "m1"}],
                                         "models_unknown": True, "models_truncated": False})
        truncated = self.attempt(8, extra={"profile": "primary",
                                           "models": [{"provider": "acme", "model": "m1"}],
                                           "models_unknown": False, "models_truncated": True})
        missing_flags = self.attempt(9, extra={"profile": "primary",
                                               "models": [{"provider": "acme", "model": "m1"}]})
        nonbool_flags = self.attempt(10, extra={"profile": "primary",
                                                "models": [{"provider": "acme", "model": "m1"}],
                                                "models_unknown": 0, "models_truncated": 0})
        leaky = self.attempt(11, extra={"profile": "primary",
                                        "models": [{"provider": "acme", "model": "m1",
                                                    "session_id": "native-1", "payload": {"x": 1}}],
                                        "models_unknown": False, "models_truncated": False,
                                        "provider_session": "s-1", "native_session_id": "n-1",
                                        "payload": {"secret": 1}})
        write_json(run_dir / "dispatch-attempts.json",
                   {"schema": 2, "dropped_attempts": 0,
                    "attempts": [known, missing, bad_profile, long_profile, malformed_pair,
                                 long_model, multiple, unknown, truncated, missing_flags,
                                 nonbool_flags, leaky]})
        facts = summarize(self.project)
        rows = {r["execution_attempt"]: r for r in facts["cache_affinity"]["attempts"]}
        self.assertEqual((rows[0]["profile"], rows[0]["provider"], rows[0]["model"]),
                         ("primary", "acme", "m1"))
        self.assertFalse(rows[0]["model_attribution_unknown"])
        for index in (1, 4, 5, 6, 7, 8, 9, 10):
            with self.subTest(index=index):
                self.assertIsNone(rows[index]["provider"])
                self.assertIsNone(rows[index]["model"])
                self.assertTrue(rows[index]["model_attribution_unknown"])
        self.assertIsNone(rows[1]["profile"])
        self.assertIsNone(rows[2]["profile"])
        self.assertIsNone(rows[3]["profile"])
        for index in (2, 3):
            with self.subTest(index=index):
                self.assertEqual((rows[index]["provider"], rows[index]["model"]),
                                 ("acme", "m1"))
                self.assertFalse(rows[index]["model_attribution_unknown"])
        self.assertEqual(rows[11]["profile"], "primary")
        self.assertEqual((rows[11]["provider"], rows[11]["model"]), ("acme", "m1"))
        self.assertFalse(rows[11]["model_attribution_unknown"])
        for row in rows.values():
            self.assertNotIn("models", row)
            self.assertNotIn("models_unknown", row)
            self.assertNotIn("models_truncated", row)
            self.assertNotIn("provider_session", row)
            self.assertNotIn("native_session_id", row)
            self.assertNotIn("session_id", row)
            self.assertNotIn("payload", row)

    def test_configured_affinity_windows_and_zero(self):
        import os
        for n in range(3):
            run_dir = self.write_usage_run(f"affinity-{n}")
            write_json(run_dir / "dispatch-attempts.json",
                       {"schema": 2, "dropped_attempts": 0,
                        "attempts": [self.attempt(0), self.attempt(1)]})
            os.utime(run_dir, (1000 + n, 1000 + n))
        for runs, affinity_runs, rows, scanned, total, run_truncated in (
                (2, 1, 1, 1, 2, True), (1, 2, 2, 1, 2, True),
                (3, 3, 0, 3, 6, False), (3, 0, 0, 0, 0, True)):
            with self.subTest(runs=runs, affinity_runs=affinity_runs, rows=rows):
                self.project.config = dataclasses.replace(self.config, usage=Usage(
                    runs_scanned=runs, cache_affinity_runs=affinity_runs, cache_affinity_rows=rows))
                affinity = summarize(self.project)["cache_affinity"]
                self.assertEqual(affinity["runs_scanned"], scanned)
                self.assertEqual(affinity["total"], total)
                self.assertEqual(affinity["runs_truncated"], run_truncated)
                self.assertEqual(len(affinity["attempts"]), min(total, rows))
                self.assertEqual(affinity["truncated"], total > rows)
                if affinity["attempts"]:
                    self.assertEqual(affinity["attempts"][0]["run"], "affinity-2")
                    self.assertEqual(affinity["attempts"][0]["execution_attempt"], 1)

    def test_dispatch_policy_controls_affinity_record_bounds(self):
        run_dir = self.write_usage_run("dispatch-policy")
        target = run_dir / "dispatch-attempts.json"
        attempts = [self.attempt(i) for i in range(66)]
        attempts[0]["ignored_payload"] = "x" * 262144
        write_json(target, {"schema": 2, "dropped_attempts": 0, "attempts": attempts})
        size = target.stat().st_size
        self.assertEqual(summarize(self.project)["cache_affinity"]["skipped_records"], 1)
        for count in (2, 66):
            self.project.config = dataclasses.replace(self.config, dispatch_evidence=DispatchEvidence(
                max_attempts=count, max_bytes=size))
            affinity = summarize(self.project)["cache_affinity"]
            self.assertEqual(affinity["total"], count)
            self.assertEqual([row["execution_attempt"] for row in affinity["attempts"]],
                             list(reversed(range(66 - count, 66))))
            self.assertEqual(affinity["truncated"], count < 66)
            self.assertEqual(affinity["runs_scanned"], 1)
            self.project.config = dataclasses.replace(self.project.config,
                dispatch_evidence=DispatchEvidence(max_attempts=count, max_bytes=size - 1))
            self.assertEqual(summarize(self.project)["cache_affinity"]["skipped_records"], 1)

    def test_bounded_truncated_most_recent_first(self):
        import os
        for n in range(3):
            run_dir = self.write_usage_run(f"run-{n}")
            attempts = [self.attempt(i, input_tokens=10, cache_read=1) for i in range(100)]
            attempts.extend([None, {}, {"execution_attempt": True}, {"execution_attempt": -1}])
            write_json(run_dir / "dispatch-attempts.json",
                       {"schema": 2, "dropped_attempts": 0, "attempts": attempts})
            os.utime(run_dir, (1000 + n, 1000 + n))
        broken = self.write_usage_run("broken")
        (broken / "dispatch-attempts.json").write_text("{broken")
        os.utime(broken, (1003, 1003))
        expected = [(f"run-{n}", i) for n in reversed(range(3)) for i in reversed(range(100))]
        for limit in (0, 2, 200, 300, 301):
            with self.subTest(limit=limit):
                self.project.config = dataclasses.replace(self.config, usage=Usage(cache_affinity_rows=limit),
                    dispatch_evidence=DispatchEvidence(max_attempts=104))
                with patch("mizu.usage._affinity_row", wraps=usage._affinity_row) as convert:
                    affinity = summarize(self.project)["cache_affinity"]
                self.assertEqual(affinity["total"], 300)
                self.assertEqual(affinity["truncated"], limit < 300)
                self.assertEqual(convert.call_count, min(limit, 300))
                self.assertEqual([(row["run"], row["execution_attempt"]) for row in affinity["attempts"]],
                                 expected[:limit])
                self.assertEqual(affinity["skipped_records"], 1)
                self.assertEqual(affinity["runs_scanned"], 4)
                self.assertFalse(affinity["runs_truncated"])

    def test_run_window_is_bounded_and_marked(self):
        import os
        for n in range(205):
            run_dir = self.project.root / "runs" / f"window-{n:032d}"
            mkdir(run_dir)
            write_json(run_dir / "dispatch-attempts.json",
                       {"schema": 2, "dropped_attempts": 0, "attempts": [self.attempt(0)]})
            stamp = 2000.0 + n
            os.utime(run_dir, (stamp, stamp))
        affinity = summarize(self.project)["cache_affinity"]
        self.assertEqual(affinity["runs_scanned"], 200)
        self.assertTrue(affinity["runs_truncated"])
        self.assertEqual(affinity["total"], 200)
        self.assertFalse(affinity["truncated"])
        self.assertEqual(len(affinity["attempts"]), 200)

    def test_symlink_and_malformed_skip(self):
        good = self.write_usage_run("c" * 32)
        write_json(good / "dispatch-attempts.json",
                   {"schema": 2, "dropped_attempts": 0, "attempts": [self.attempt(0)]})
        broken = self.write_usage_run("d" * 32)
        (broken / "dispatch-attempts.json").write_text("{broken")
        linked = self.write_usage_run("e" * 32)
        try:
            (linked / "dispatch-attempts.json").symlink_to(good / "dispatch-attempts.json")
        except OSError:
            self.skipTest("symlinks unavailable")
        shapeless = self.write_usage_run("g" * 32)
        write_json(shapeless / "dispatch-attempts.json", {"schema": 1})
        facts = summarize(self.project)
        affinity = facts["cache_affinity"]
        self.assertGreaterEqual(affinity["skipped_records"], 3)
        self.assertEqual(facts["totals"]["runs"], 4)
        self.assertTrue(all(r["run"] == "c" * 32 for r in affinity["attempts"]))

    def test_old_dispatch_format_and_missing_sequence_identity_are_skipped(self):
        run_dir = self.write_usage_run("i" * 32)
        target = run_dir / "dispatch-attempts.json"
        write_json(target, {"schema": 1, "dropped_attempts": 0,
                            "attempts": [self.attempt(0)]})
        affinity = summarize(self.project)["cache_affinity"]
        self.assertEqual(affinity["attempts"], [])
        self.assertEqual(affinity["skipped_records"], 1)
        write_json(target, {"schema": 2, "dropped_attempts": 0,
                            "attempts": [{k: v for k, v in self.attempt(0).items()
                                          if k != "dispatch_sequence_id"}]})
        affinity = summarize(self.project)["cache_affinity"]
        self.assertEqual(affinity["attempts"], [])
        self.assertEqual(affinity["total"], 0)

    def test_cli_presence_preserves_existing_output(self):
        self.write_usage_run("h" * 32, usage=None)
        args = parser().parse_args(["--config", str(self.file), "usage", "sample"])
        result = execute(args)
        self.assertIn("cache_affinity", result)
        self.assertIn("attempts", result["cache_affinity"])
        self.assertIn("total", result["cache_affinity"])
        self.assertIn("truncated", result["cache_affinity"])
        self.assertIn("skipped_records", result["cache_affinity"])
        self.assertIn("runs_scanned", result["cache_affinity"])
        self.assertIn("runs_truncated", result["cache_affinity"])
        self.assertIn("recent_entries", result)
        self.assertIn("Not a bill", result["note"])
