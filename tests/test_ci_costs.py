"""Bounded synthetic cost observations; no external adapter or CI reruns."""
import dataclasses
import importlib.util
import json
import subprocess
import sys
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch

from support import ci_binding, Fixture
from mizu_development import vcs

DRIVER = (Path(__file__).resolve().parents[1] / "examples" / "development"
          / "drivers" / "ci_costs_driver.py")
_SPEC = importlib.util.spec_from_file_location("ci_costs_driver", DRIVER)
ci_costs_driver = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(ci_costs_driver)
observed_costs = ci_costs_driver.observed_costs
from mizu_development.ci_requests import CiRequests, member_id, request_id
from mizu_development.driver_config import EvidenceBounds
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import lock, read_json
from mizu_development.publication import Publication
from mizu.runtime import Context
from mizu.protocol import tool_definitions
from mizu_development import vcs_responses

SHA = "a" * 40
PUB = "b" * 64
DAY = "2026-07-20"
RUN = "exec:α / west"
GROUP = "pipeline:build #1"
NAMESPACE = "tenant:west region"


def check(**changes):
    return {"check": "core", "state": "success", "sha": SHA, "run": RUN,
            "namespace": NAMESPACE, "group": GROUP, "attempt": 1, "started_at": "2026-07-21T00:00:00+00:00",
            "completed_at": "2026-07-21T00:01:00+00:00", **changes}


def request(**changes):
    return {"date": DAY, "request_id": "c" * 64, "publication_id": PUB, "sha": SHA,
            "workflows": ["ci"], "runs": [{"workflow": "ci", "run_id": RUN, "head_sha": SHA}],
            "covered": [], "state": "resolved", **changes}


def page(*rows):
    return {"items": list(rows), "offset": 0, "limit": 8, "total": len(rows),
            "truncated": False, "scan_stopped": False, "next_offset": None}


def status(*rows, publication=PUB, sha=SHA):
    return {"evidence_id": "observation", "evidence": "vcs-read/observation.json",
            "result": {"checks": vcs_responses.parse_status_checks({"checks": list(rows)}),
                       "publication": {"publication_id": publication, "published_sha": sha}}}


class IdentityTests(unittest.TestCase):
    def test_typed_bundle_and_legacy_stay_distinct(self):
        row = vcs_responses.parse_status_checks({"checks": [check()]})[0]
        self.assertEqual(row["job_seconds"], 60)
        self.assertEqual(tuple(row[key] for key in ("run", "group", "namespace", "attempt")),
                         (RUN, GROUP, NAMESPACE, 1))
        legacy = {"check": "core", "state": "success", "sha": SHA, "run": "opaque"}
        self.assertNotIn("namespace", vcs_responses.parse_status_checks({"checks": [legacy]})[0])
        del legacy["run"]
        self.assertNotIn("group", vcs_responses.parse_status_checks({"checks": [legacy]})[0])

    def test_every_partial_or_malformed_bundle_denies_whole_response(self):
        from itertools import combinations

        bad = []
        identity = {key: check()[key] for key in ("run", "group", "namespace", "attempt")}
        base = {key: value for key, value in check().items() if key not in identity}
        for size in range(1, 4):
            for keys in combinations(identity, size):
                if keys != ("run",):  # run alone remains a valid legacy wake identity
                    bad.append({**base, **{key: identity[key] for key in keys}})
        for key, values in {
            "run": [1, "", "x" * 129, None],
            "group": [1, "", "x" * 129, None, [], {}],
            "namespace": [1, "", "x" * 257, None, [], {}],
            "attempt": [True, False, 0, -1, 1.0, "1", 1073741825, None, float("inf"), float("nan")],
        }.items():
            bad.extend(check(**{key: value}) for value in values)
        for key in ("run", "group", "namespace"):
            bad.extend(check(**{key: "x" + control})
                       for control in ("\n", "\r", "\t", "\x00", "\x1b", "\x7f", "\x85", "\u202e"))
        for key in ("workflow_run_id", "job_id", "run_attempt", "repository"):
            bad.append(check(**{key: "obsolete"}))
        for row in bad:
            with self.subTest(row=row), self.assertRaises(Denied):
                vcs_responses.parse_status_checks({"checks": [check(), row]})

    def test_opaque_text_preserves_exact_values_and_accepts_bounds(self):
        for changes in ({"run": "x" * 128, "group": "y" * 128,
                         "namespace": "z" * 256, "attempt": 1073741824},
                        {"run": "001", "group": "1", "namespace": "not owner/name: α"},
                        {"run": "same", "group": "same", "namespace": "../many / segments"}):
            row = vcs_responses.parse_status_checks({"checks": [check(**changes)]})[0]
            for key, value in changes.items():
                self.assertEqual(row[key], value)


class ProjectionTests(unittest.TestCase):
    def test_exact_join_dedups_polls_but_counts_attempts_and_groups(self):
        read = Mock(return_value=status(check(), check(), check(attempt=2),
                                        check(group="other group")))
        out = observed_costs(page(request(), request(request_id="d" * 64)), read)
        read.assert_called_once_with(PUB)
        self.assertEqual(out["observed_wall_seconds"], 180)
        self.assertEqual(out["days"][0]["timed_executions"], 3)
        self.assertEqual(out["conflicting_execution_day_observations"], 0)
        self.assertFalse(out["namespace_conflict"])
        self.assertEqual(out["namespace"], NAMESPACE)
        self.assertEqual(out["days"][0]["date"], DAY)  # completion is next day
        self.assertEqual(out["coverage"], "partial")
        self.assertEqual(out["days"][0]["requests"][0]["status_evidence"]["evidence_id"], "observation")
        # Re-reading observations is not a persistent accumulator.
        self.assertEqual(observed_costs(page(request()), read)["observed_wall_seconds"], 180)

    def test_distinct_receipt_observations_share_only_exact_execution_tuples(self):
        other = "f" * 64
        observations = {PUB: status(check()),
                        other: status(check(), check(attempt=2), publication=other)}
        read = Mock(side_effect=observations.__getitem__)
        out = observed_costs(page(request(), request(publication_id=other)), read)
        self.assertEqual(read.call_count, 2)
        self.assertEqual(out["observed_wall_seconds"], 120)
        self.assertEqual(out["days"][0]["timed_executions"], 2)

    def test_sha_run_and_publication_must_all_match(self):
        for row in (check(sha="d" * 40), check(run="unrequested")):
            out = observed_costs(page(request()), lambda _: status(row))
            self.assertIsNone(out["observed_wall_seconds"])
            self.assertEqual(out["days"][0]["requests"][0]["unmatched_rows"], 1)
        for observation in (status(check(), sha="e" * 40), status(check(), publication="f" * 64)):
            out = observed_costs(page(request()), lambda _: observation)
            self.assertIsNone(out["observed_wall_seconds"])
            self.assertEqual(out["days"][0]["requests"][0]["status"], "publication_mismatch")

    def test_run_join_is_exact_and_never_uses_group(self):
        for run, group in (("unrequested", RUN), (RUN.upper(), GROUP),
                           (" " + RUN, GROUP), ("001", "1")):
            dispatch = request() if run != "001" else request(
                runs=[{"workflow": "ci", "run_id": "1", "head_sha": SHA}])
            out = observed_costs(page(dispatch), lambda _: status(check(run=run, group=group)))
            report = out["days"][0]["requests"][0]
            self.assertIsNone(out["observed_wall_seconds"])
            self.assertEqual(report["unmatched_rows"], 1)
            self.assertEqual(report["unobserved_run_ids"], [dispatch["runs"][0]["run_id"]])

    def test_exact_runs_and_groups_are_distinct_but_check_names_are_not_identity(self):
        runs = [{"workflow": str(i), "run_id": run, "head_sha": SHA}
                for i, run in enumerate((RUN, "001", "1"))]
        out = observed_costs(page(request(runs=runs)), lambda _: status(
            check(), check(check="renamed"), check(run="001"), check(run="1"),
            check(group=GROUP.upper()), check(group=" " + GROUP)))
        self.assertEqual(out["observed_wall_seconds"], 300)
        self.assertEqual(out["days"][0]["timed_executions"], 5)
        self.assertEqual(out["days"][0]["requests"][0]["unobserved_run_ids"], [])

    def test_namespace_conflicts_across_receipts_are_exact_and_page_local(self):
        other = "f" * 64
        for namespace in (NAMESPACE.upper(), " " + NAMESPACE):
            observations = {PUB: status(check()), other: status(
                check(namespace=namespace), publication=other)}
            out = observed_costs(page(request(), request(publication_id=other)), observations.__getitem__)
            self.assertTrue(out["namespace_conflict"])
            self.assertIsNone(out["observed_wall_seconds"])
            self.assertEqual([row["unmatched_rows"] for row in out["days"][0]["requests"]], [1, 1])
            self.assertEqual(observed_costs(page(request()), observations.__getitem__)["observed_wall_seconds"], 60)

    def test_conflicting_namespaces_cannot_join(self):
        out = observed_costs(page(request()), lambda _: status(check(), check(namespace="other/project")))
        self.assertTrue(out["namespace_conflict"])
        self.assertIsNone(out["namespace"])
        self.assertIsNone(out["observed_wall_seconds"])
        self.assertEqual(out["days"][0]["requests"][0]["unmatched_rows"], 2)

    def test_legacy_missing_running_and_unresolved_are_visible(self):
        legacy = {key: value for key, value in check().items()
                  if key not in {"group", "namespace", "attempt"}}
        running = check(group="running group", state="in_progress")
        del running["completed_at"]
        no_times = check(group="untimed group")
        del no_times["completed_at"], no_times["started_at"]
        out = observed_costs(page(request(), request(request_id="d" * 64, runs=[], state="unresolved")),
                             lambda _: status(legacy, running, no_times, check()))
        self.assertEqual(out["observed_wall_seconds"], 60)
        first, unresolved = out["days"][0]["requests"]
        self.assertEqual((first["identityless_rows"], first["running_rows"], first["missing_duration_rows"]),
                         (1, 1, 2))
        self.assertEqual(unresolved["state"], "unresolved")
        self.assertEqual(unresolved["matched_rows"], 0)
        self.assertEqual(unresolved["unmatched_rows"], 3)

    def test_not_dispatched_attempt_never_reads_status_or_implies_cost(self):
        read = Mock(side_effect=AssertionError("no CI run means no status attribution"))
        row = request(runs=[], state="not_dispatched", attempt=1,
                      reason_code="pre_dispatch_refusal")
        out = observed_costs(page(row), read)
        read.assert_not_called()
        report = out["days"][0]["requests"][0]
        self.assertEqual(report["status"], "not_dispatched")
        self.assertEqual(report["unobserved_run_ids"], [])
        self.assertIsNone(out["observed_wall_seconds"])

    def test_absent_coverage_is_null_not_zero(self):
        for observation in (status(), status({"check": "legacy", "state": "success", "sha": SHA})):
            out = observed_costs(page(request()), lambda _: observation)
            self.assertIsNone(out["observed_wall_seconds"])
            self.assertFalse(out["namespace_conflict"])
            self.assertIsNone(out["namespace"])
        read = Mock(side_effect=Denied("unavailable"))
        out = observed_costs(page(request(), request(request_id="d" * 64)), read)
        read.assert_called_once_with(PUB)
        self.assertIsNone(out["observed_wall_seconds"])
        self.assertEqual(out["days"][0]["requests"][0]["status"], "unavailable")
        empty = observed_costs(page(), read)
        self.assertIsNone(empty["observed_wall_seconds"])
        self.assertFalse(empty["namespace_conflict"])
        self.assertIsNone(empty["namespace"])
        zero = check(completed_at=check()["started_at"])
        self.assertEqual(observed_costs(page(request()), lambda _: status(zero))["observed_wall_seconds"], 0)

    def test_running_and_missing_duration_states_do_not_become_cost(self):
        terminal_without_end = check(state="success")
        del terminal_without_end["completed_at"]
        running_with_interval = check(state="in_progress", group="running group")
        out = observed_costs(page(request()),
                             lambda _: status(terminal_without_end, running_with_interval))
        report = out["days"][0]["requests"][0]
        self.assertIsNone(out["observed_wall_seconds"])
        self.assertEqual(report["running_rows"], 1)
        self.assertEqual(report["missing_duration_rows"], 1)
        self.assertEqual(report["state_timing_conflicts"], 1)

    def test_conflicting_duration_or_day_is_not_arbitrarily_selected(self):
        for requests, rows, expected_conflicts in (
                ([request()], [check(), check(completed_at="2026-07-21T00:02:00Z")], 1),
                ([request(), request(date="2026-07-21")], [check()], 2)):
            out = observed_costs(page(*requests), lambda _: status(*rows))
            self.assertIsNone(out["observed_wall_seconds"])
            self.assertEqual(out["conflicting_execution_day_observations"], expected_conflicts)

    def test_conflicting_sha_for_exact_execution_cannot_double_count(self):
        other, other_sha = "f" * 64, "d" * 40
        observations = {PUB: status(check()), other: status(
            check(sha=other_sha), publication=other, sha=other_sha)}
        other_request = request(publication_id=other, sha=other_sha,
                                runs=[{"workflow": "ci", "run_id": RUN, "head_sha": other_sha}])
        out = observed_costs(page(request(), other_request), observations.__getitem__)
        self.assertIsNone(out["observed_wall_seconds"])
        self.assertEqual(out["conflicting_execution_day_observations"], 1)

    def test_projection_never_mutates_dispatch_or_status_evidence(self):
        import copy

        dispatches, observation = page(request()), status(check(), check())
        before = copy.deepcopy((dispatches, observation))
        observed_costs(dispatches, lambda _: observation)
        self.assertEqual((dispatches, observation), before)


class CostReadTests(Fixture):
    def setUp(self):
        super().setUp()
        publication = Publication(self.project.root, "e" * 40, "c" * 64, "published", "push",
                                  projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        self.receipt = publication.complete(intent, SHA)
        self.store = CiRequests(self.project.root)
        role = dataclasses.replace(self.config.roles["worker"], capabilities=("vcs_read",))
        run = self.project.root / "runs" / "cost-observation"
        run.mkdir(parents=True)
        self.ctx = Context(self.config, self.project, role, run,
                           self.project.snapshots.get(), self.project.workspace)
        patcher = patch("mizu.host_drivers.observe", side_effect=self.observe)
        self.observed = patcher.start()
        self.addCleanup(patcher.stop)

    def observe(self, config, project, driver_name, request):
        """One external-untrusted observation from the operator's driver."""
        self.assertIs(config, self.ctx.config)
        self.assertIs(project, self.ctx.project)
        self.assertEqual(driver_name, "ci_costs")
        report = observed_costs(request["page"], request["statuses"])
        return {"appended": 1, "observations": [{
            "driver": "ci_costs", "kind": "ci_costs", "summary": "Observed runner wall time",
            "observed_at": "2026-07-21T00:00:00+00:00",
            "detail": json.dumps(report, separators=(",", ":"))}]}

    def dispatch(self, workflows=("ci",), publication=None, resolved=True):
        pub = publication or self.receipt["publication_id"]
        if publication is not None:
            with lock(self.store.lock):
                self.store._establish_empty_locked(pub)
        batch = request_id(pub, SHA, list(workflows))
        for workflow in workflows:
            identity = member_id(request_id(pub, SHA, [workflow]), batch)
            base = {**ci_binding(identity, pub), "sha": SHA, "workflows": [workflow],
                    "attempt": 1, "covered": []}
            if len(workflows) > 1:
                base.update(batch_id=batch, batch_workflows=sorted(workflows))
            self.store.mark_dispatch(identity, {**base, "dispatched_at": "2026-07-21T08:59:00+09:00"})
            if resolved:
                self.store.record_outcome(identity, {**base, "requested_at": "2026-07-21T00:05:00Z",
                                                     "runs": [{"workflow": workflow, "run_id": RUN, "head_sha": SHA}]})
        return batch

    def test_real_receipt_path_status_evidence_and_dispatch_utc_day(self):
        self.dispatch()
        self.dispatch(("lint", "docs"))  # two singleton markers sharing one batch id
        with patch("mizu_development.vcs.invoke", return_value={"checks": [check()]}) as provider:
            out = self.ctx.handle("vcs_read", {"op": "ci_costs"})
        self.assertEqual(provider.call_count, 1)
        params = provider.call_args.args[1]
        self.assertEqual((params["branch"], params["sha"]), ("published", SHA))
        self.assertEqual(out["observed_wall_seconds"], 60)
        self.assertEqual(out["days"][0]["date"], DAY)
        self.assertEqual(out["total"], 3)
        # The report is external-untrusted data; the kernel owns the envelope.
        self.assertEqual(out["op"], "ci_costs")
        self.assertEqual(out["trust"], "external-untrusted")
        persisted = read_json(self.ctx.run_dir / out["evidence"])
        self.assertEqual(out["evidence_id"], persisted["evidence_id"])
        self.assertEqual(out["evidence"], persisted["evidence"])
        self.assertEqual(out["result"], persisted["result"])
        evidence = out["days"][0]["requests"][0]["status_evidence"]["evidence"]
        retained = read_json(self.ctx.run_dir / evidence)
        self.assertEqual(retained["result"]["publication"]["publication_id"], self.receipt["publication_id"])
        self.assertEqual(read_json(self.ctx.run_dir / out["evidence"])["result"], out["result"])

    def test_costs_require_a_route_before_any_status_read(self):
        self.dispatch()
        config = dataclasses.replace(self.config, drivers={}, vcs={**self.config.vcs, "command": ["adapter"]})
        self.ctx.config = config
        with patch("mizu_development.vcs.invoke", side_effect=AssertionError("no provider")):
            for call in (self.ctx.handle, self.ctx.dispatch):
                with self.assertRaisesRegex(Denied, "ci_costs"):
                    call("vcs_read", {"op": "ci_costs"})
        role = self.ctx.role
        for settings, workspace, remote, costs in (
                (config, "read", True, False), (self.config, "read", False, True),
                (config, "none", False, False)):
            tools = tool_definitions(role.capabilities, role=dataclasses.replace(role, workspace=workspace),
                                     config=settings)
            read = next(t for t in tools if t["operation"] == "vcs_read")
            fields = read["inputSchema"]["properties"]
            ops = fields["op"]["enum"]
            self.assertTrue({"publications", "ci_requests"} <= set(ops))
            self.assertEqual("status" in ops, remote)
            self.assertEqual("artifact" in fields, remote)
            self.assertEqual("ci_costs" in ops, costs)
            self.assertEqual("ci_costs" in read["description"], costs)

    def test_no_provider_calls_from_count_listing_or_invalid_receipt(self):
        self.dispatch(publication=PUB, resolved=False)
        with patch("mizu_development.vcs.invoke", side_effect=AssertionError("no provider")):
            counts = self.ctx.handle("vcs_read", {"op": "ci_requests"})
            out = self.ctx.handle("vcs_read", {"op": "ci_costs"})
        self.assertEqual(counts["total"], 1)
        self.assertIsNone(out["observed_wall_seconds"])
        self.assertEqual(out["days"][0]["requests"][0]["state"], "unresolved")

    def test_malformed_status_is_unavailable_without_erasing_dispatch(self):
        self.dispatch()
        with patch("mizu_development.vcs.invoke", return_value={"checks": [check(attempt=0)]}):
            out = self.ctx.handle("vcs_read", {"op": "ci_costs"})
        self.assertEqual(out["total"], 1)
        self.assertIsNone(out["observed_wall_seconds"])
        self.assertEqual(out["days"][0]["requests"][0]["status"], "unavailable")

    def test_pagination_and_bounded_status_calls(self):
        for i in range(10):
            self.dispatch((f"workflow-{i}",))
        with patch("mizu_development.vcs.invoke", return_value={"checks": [check()]}) as provider:
            first = self.ctx.handle("vcs_read", {"op": "ci_costs"})
            second = self.ctx.handle("vcs_read", {"op": "ci_costs", "limit": 2, "offset": 8})
        self.assertEqual(provider.call_count, 2)  # one receipt per page
        self.assertEqual(len(first["days"][0]["requests"]), 8)
        self.assertEqual(len(second["days"][0]["requests"]), 2)
        self.assertEqual(first["next_offset"], 8)
        self.assertIsNone(second["next_offset"])
        self.assertTrue(first["truncated"] and second["truncated"])
        first_ids = {r["request_id"] for r in first["days"][0]["requests"]}
        self.assertFalse(first_ids & {r["request_id"] for r in second["days"][0]["requests"]})

    def test_configured_name_and_record_limits_reach_both_runtime_views(self):
        identities = sorted(self.dispatch((f"workflow-{i}",)) for i in range(3))
        # The name prefix includes non-record names and duplicate identities.
        unrelated = self.store.root / "!unrelated"
        for names, records, total, unknown in (
                (100, 100, 3, False), (100, 1, 1, False), (100, 2, 2, False),
                (1, 100, 0, True), (3, 100, 1, True), (100, 100, 3, True)):
            if unknown:
                unrelated.touch()
            else:
                unrelated.unlink(missing_ok=True)
            policy = EvidenceBounds(name_processing_limit=names, record_limit=records)
            self.ctx.config = dataclasses.replace(self.config, ci_requests=policy)
            for op in ("ci_requests", "ci_costs"):
                with self.subTest(policy=policy, op=op), patch(
                        "mizu_development.vcs.invoke", return_value={"checks": [check()]}):
                    out = self.ctx.handle("vcs_read", {"op": op})
                    self.assertEqual(out["total"], total)
                    self.assertEqual(out["scan_stopped"], total < 3 or unknown)
                    rows = [row for day in out["days"]
                            for row in day["items" if op == "ci_requests" else "requests"]]
                    self.assertEqual([row["request_id"] for row in rows], identities[:total])
                    self.assertEqual([row["state"] for row in rows], ["resolved"] * total)
        # Direct consumers still get the original defaults, independent of runtime policy.
        self.assertEqual(self.store.policy, EvidenceBounds())
        self.assertEqual(self.store.daily()["total"], 3)

    def test_configured_offset_range_keeps_fixed_page_caps(self):
        for record_limit in (1, 1001):
            store = CiRequests(self.project.root, EvidenceBounds(record_limit=record_limit))
            with self.subTest(record_limit=record_limit):
                self.assertEqual(store.page(offset=record_limit - 1)["items"], [])
                with self.assertRaises(Denied):
                    store.page(offset=record_limit)
                with self.assertRaises(Denied):
                    store.daily(limit=101)
                with self.assertRaises(Denied):
                    store.page(limit=9)

    def test_eight_distinct_receipts_never_exceed_eight_status_calls(self):
        for i in range(9):
            self.dispatch(publication=f"{i:064x}")
        from mizu_development import vcs_read_tool
        with patch.object(vcs_read_tool, "read", wraps=vcs_read_tool.read) as read:
            self.ctx.handle("vcs_read", {"op": "ci_costs"})
        self.assertEqual(sum(call.args[1]["op"] == "status" for call in read.call_args_list), 8)

    def test_bounds_and_op_specific_arguments_fail_closed(self):
        with patch("mizu_development.vcs.invoke", side_effect=AssertionError("no provider")):
            for args in ({"limit": 0}, {"limit": 9}, {"limit": True}, {"offset": -1},
                         {"offset": 1000}, {"offset": 1.0}, {"branch": "published"}):
                with self.subTest(args=args), self.assertRaises(Denied):
                    self.ctx.handle("vcs_read", {"op": "ci_costs", **args})
            for op in ("ci_requests", "status", "publications"):
                with self.assertRaises(Denied):
                    self.ctx.handle("vcs_read", {"op": op, "limit": 1})
        self.assertEqual(self.store.page(offset=999)["items"], [])


class DriverProcessTests(unittest.TestCase):
    def test_main_reports_one_bounded_schema_observation(self):
        payload = {"page": page(request()), "statuses": {PUB: status(check())}}
        result = subprocess.run([sys.executable, str(DRIVER)],
                                input=json.dumps(payload), text=True,
                                capture_output=True, check=True)
        observations = json.loads(result.stdout)["observations"]
        self.assertEqual(len(observations), 1)
        observation = observations[0]
        self.assertEqual((observation["driver"], observation["kind"]), ("ci_costs", "ci_costs"))
        self.assertNotIn("digest", observation)
        self.assertLessEqual(len(observation["summary"]), 4096)
        self.assertLessEqual(len(observation["detail"]), 16384)
        stamp = datetime.fromisoformat(observation["observed_at"])
        self.assertIsNotNone(stamp.tzinfo)
        report = json.loads(observation["detail"])
        self.assertEqual(report["observed_wall_seconds"], 60)
        self.assertEqual(report["measure"], "runner_wall_seconds")
        self.assertEqual(report["coverage"], "partial")
