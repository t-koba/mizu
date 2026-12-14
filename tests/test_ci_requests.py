"""CI requests: one run per workflow at an exact published commit.

Offline only: the adapter is a local double, no provider, no publication.
"""
import contextlib
import dataclasses
import datetime as dt
import inspect
import json
import os
import shutil
import sys
import threading
import uuid
from pathlib import Path
from unittest.mock import patch

from support import Fixture, ScriptDriver
from mizu import ci_requests
from mizu.ci_requests import (ACTIVITY, CI_DIAGNOSTIC_RECORD_BYTES, RECORD_BYTES,
                              CiRequests, _summary, _unresolved_summary, request_id)
from mizu.config import CiRequestEvidence, PublicationEvidence
from mizu.errors import Busy, Denied, LimitExceeded
from mizu.fs import (canonical, digest, lock as kernel_lock, mkdir,
                     read_json, write_json)
from mizu.protocol import tool_definitions
from mizu.project import Project
from mizu.publication import Publication
from mizu.distribution import public_source_identity
from mizu import vcs
from mizu.process import adapter_text_diagnostic
from mizu.runtime import Context, Engine

SHA = "a" * 40
OTHER_SHA = "b" * 40


def adapter_response(payload, request):
    """Build exact wire envelopes for the run and refusal fixtures below."""
    by_name = {row["workflow"]: row for row in request["workflows"]}
    if "outcome" in payload:
        rows = [{**request["workflows"][0], **payload}]
    elif "runs" in payload:
        rows = [{**by_name.get(run["workflow"], {**request["workflows"][0],
                                                  "workflow": run["workflow"]}),
                 **{key: payload[key] for key in ("request_id", "attempt") if key in payload},
                 "outcome": "run", "run": run} for run in payload["runs"]]
    else:
        return payload
    return {"publication_id": request["publication_id"], "sha": request["sha"], "outcomes": rows}


def adapter_settings(payload, **extra):
    code = ("import sys,json\n" + inspect.getsource(adapter_response)
            + f"print(json.dumps(adapter_response(json.loads({json.dumps(payload)!r}), json.load(sys.stdin))))")
    settings = {"command": [sys.executable, "-c", code], "timeout_seconds": 5,
                "max_bytes": 524288, "request_grant": True}
    settings.update(extra)
    return settings


def runs(head_sha=SHA, workflow="ci", run_id="run-1"):
    return {"runs": [{"workflow": workflow, "run_id": run_id,
                      "head_sha": head_sha, "url": "https://ci.invalid/1"}]}


class CiRequestTests(Fixture):
    def setUp(self):
        super().setUp()
        self.publication = Publication(self.project.root, "e" * 40, "c" * 64, "published", "push",
                                       projection=public_source_identity({}))
        intent, _ = self.publication.prepare("approval", "run")
        self.publication.mark_dispatch()
        self.receipt = self.publication.complete(intent, SHA)

    def context(self, payload, **extra):
        config = dataclasses.replace(self.config, vcs=adapter_settings(payload, **extra))
        drop = extra.pop("drop", ())
        add = extra.pop("add", ())
        capabilities = [name for name in config.roles["worker"].capabilities
                         if name not in drop] + ["vcs_request"] + list(add)
        role = dataclasses.replace(config.roles["worker"], capabilities=tuple(capabilities))
        config = dataclasses.replace(config, roles={**config.roles, "worker": role})
        # The work-item store carries the same VCS settings as the runtime, so
        # a CI wait is registrable exactly when the runtime says it is.
        self.project = Project(config, "sample")
        run = self.project.root / "runs" / uuid.uuid4().hex
        mkdir(run)
        return Context(config, self.project, role, run, self.project.snapshots.get(),
                       self.project.workspace)

    def request(self, ctx, workflows=("ci",), attempt=None):
        args = {"publication_id": self.receipt["publication_id"],
                "workflows": list(workflows)}
        if attempt is not None:
            args["attempt"] = attempt
        return ctx.handle("vcs_request", args)

    def test_request_runs_at_the_published_commit_and_records_it(self):
        ctx = self.context(runs())
        out = self.request(ctx)
        self.assertEqual(out["sha"], SHA)
        self.assertEqual(out["publication_id"], self.receipt["publication_id"])
        self.assertEqual(out["runs"][0]["run_id"], "run-1")
        self.assertFalse(out["replayed"])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        stored = CiRequests(self.project.root).outcome(identity)
        self.assertEqual(stored["runs"][0]["head_sha"], SHA)
        self.assertIsNotNone(CiRequests(self.project.root).dispatched(identity))

    def pending_marker(self, **fields):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"], fields.get("attempt", 1))
        store = CiRequests(self.project.root, self.config.ci_requests)
        marker = {"request_id": identity, "publication_id": self.receipt["publication_id"],
                  "sha": SHA, "workflows": ["ci"],
                  "dispatched_at": "2026-10-20T00:00:00+00:00", **fields}
        store.mark_dispatch(identity, marker)
        return store, identity, marker

    def legacy_unknown(self, store, identity, marker):
        record = {key: value for key, value in marker.items() if key != "dispatched_at"}
        record.update(outcome="unknown", reason_code="dispatch_outcome_timeout", runs=[],
                      requested_at="2026-10-21T00:00:00+00:00", unknown_after_seconds=86400,
                      dispatch_digest=digest(canonical(marker)))
        store.record_outcome(identity, record)
        return record

    def test_reconciliation_binds_runs_without_dispatch_and_replays(self):
        store, identity, marker = self.pending_marker()
        ctx = self.context({**runs(), "request_id": identity, "attempt": 1})
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch, \
                patch("mizu.vcs.invoke", wraps=vcs.invoke) as invoke:
            result = self.request(ctx)
        dispatch.assert_not_called()
        self.assertEqual(invoke.call_args.args[1], {
            "op": "reconcile_runs", "publication_id": self.receipt["publication_id"],
            "sha": SHA, "workflows": [{"workflow": "ci", "request_id": identity, "attempt": 1}]})
        self.assertEqual(result["runs"], runs()["runs"])
        self.assertEqual(store.dispatched(identity), marker)
        self.assertEqual(store.daily()["days"][0]["items"][0]["state"], "resolved")
        with patch("mizu.vcs.invoke") as invoke:
            self.assertEqual(self.request(ctx), result)
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(ctx, attempt=2)
        invoke.assert_not_called()

    def test_reconciliation_unknown_malformed_or_lost_never_authorizes_dispatch(self):
        store, identity, marker = self.pending_marker()
        good = {**runs(), "request_id": identity, "attempt": 1}
        # None of these old or malformed envelopes may become a workflow proof.
        bad = [
            {"outcome": "unknown"},
            {"outcome": "unknown", "request_id": identity, "attempt": 1, "runs": []},
            {}, runs(), {**good, "request_id": "0" * 64}, {**good, "attempt": 2},
            {**good, "attempt": True}, {**good, "extra": 1},
            {**good, **runs(head_sha=OTHER_SHA)}, {**good, **runs(workflow="other")},
            {**good, "runs": []},
            {"outcome": "not_dispatched", "request_id": identity, "attempt": 2,
             "reason_code": "provider_rejected"},
            {"outcome": "not_dispatched", "request_id": identity, "attempt": 1,
             "reason_code": "unbounded arbitrary reason"},
            Denied("adapter call lost")]
        for payload in bad:
            with self.subTest(payload=payload), \
                    patch("mizu.runtime._vcs.request_runs_via") as dispatch, \
                    patch("mizu.vcs.invoke", **({"side_effect": payload} if isinstance(payload, Exception)
                                              else {"return_value": payload})):
                ctx = self.context({})
                with patch("mizu.context_vcs_request_tools.now", return_value="2036-10-21T00:00:00+00:00"):
                    with self.assertRaises(Denied):
                        self.request(ctx)
                    with self.assertRaisesRegex(Denied, "preceding"):
                        self.request(ctx, attempt=2)
                dispatch.assert_not_called()
                self.assertIsNone(store.outcome(identity))
                self.assertEqual(store.dispatched(identity), marker)
                self.assertFalse(store._path(identity, "request").exists())
                self.assertFalse(store._path(identity, "resolution").exists())
                self.assertIsNone(store.dispatched(request_id(self.receipt["publication_id"],
                                                             SHA, ["ci"], 2)))
                self.assertEqual(store.daily()["days"][0]["items"][0]["state"], "unresolved")

    def test_reconciled_no_dispatch_alone_authorizes_next_attempt(self):
        store, identity, _ = self.pending_marker()
        ctx = self.context({"outcome": "not_dispatched", "request_id": identity,
                            "attempt": 1, "reason_code": "provider_rejected"})
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            result = self.request(ctx)
        dispatch.assert_not_called()
        self.assertEqual(result["reason_code"], "provider_rejected")
        self.assertEqual(store.outcome(identity)["outcome"], "not_dispatched")
        second = self.request(self.context(runs()), attempt=2)
        self.assertNotIn("possibly_duplicate_spend", second)
        self.assertNotIn("possibly_duplicate_spend", store.dispatched(second["request_id"]))
        self.assertTrue(self.request(self.context({}), attempt=2)["replayed"])

    def test_unknown_diagnostic_is_returned_but_does_not_settle_the_attempt(self):
        store, identity, marker = self.pending_marker()
        payload = {"outcome": "unknown", "request_id": identity, "attempt": 1,
                   "diagnostic": "abcdefgh"}
        ctx = self.context(payload, diagnostic_bytes=4)
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            result = self.request(ctx)
        dispatch.assert_not_called()
        self.assertEqual(result["outcomes"][0]["outcome"], "unknown")
        self.assertIn("tail capped at 4 bytes):\nefgh", result["outcomes"][0]["diagnostic"])
        self.assertEqual(store.dispatched(identity), marker)
        self.assertIsNone(CiRequests(self.project.root).outcome(identity))
        self.assertFalse(store._path(identity, "request").exists())

    def test_unknown_query_neither_registers_nor_completes_covered_waits(self):
        ctx = self.context({"malformed": True}, poll_enabled=True)
        covered = self.covered_item()
        before = self.project.work_items.get(covered["id"])
        with self.assertRaises(Denied):
            self.request_covered(ctx, [covered])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        ctx = self.context({"outcome": "unknown", "request_id": identity, "attempt": 1},
                           poll_enabled=True)
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            result = self.request_covered(ctx, [covered])
        self.assertEqual(result["outcomes"][0]["outcome"], "unknown")
        dispatch.assert_not_called()
        self.assertEqual(self.project.work_items.get(covered["id"]), before)
        self.assertIsNone(CiRequests(self.project.root).outcome(identity))
        ctx = self.context({"outcome": "not_dispatched", "request_id": identity,
                            "attempt": 1, "reason_code": "provider_rejected"}, poll_enabled=True)
        result = self.request_covered(ctx, [covered])
        self.assertEqual(result["coverage"]["not_applied"], [covered["id"]])
        self.assertEqual(self.project.work_items.get(covered["id"]), before)

    def test_reconciled_runs_apply_only_the_recorded_coverage(self):
        ctx = self.context({}, poll_enabled=True)
        covered = self.covered_item()
        other = self.covered_item("other")
        with self.assertRaises(Denied):
            self.request_covered(ctx, [covered])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        ctx = self.context({**runs(), "request_id": identity, "attempt": 1}, poll_enabled=True)
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            result = self.request_covered(ctx, [other])
        dispatch.assert_not_called()
        self.assertEqual(result["coverage"]["not_applied"], [other["id"]])
        item = self.project.work_items.get(covered["id"])
        self.assertEqual((item["status"], item["rev"], item["holder"]), ("blocked", 2, "worker"))
        self.assertEqual(item["wait"]["sha"], SHA)
        self.assertEqual(self.project.work_items.get(other["id"])["status"], "open")

    def test_reconciliation_requires_the_request_grant_before_querying(self):
        _, identity, _ = self.pending_marker()
        with patch("mizu.vcs.invoke") as invoke:
            with self.assertRaises(Denied):
                vcs.reconcile_runs_via({"request_grant": False}, self.receipt["publication_id"], SHA,
                                       [{"workflow": "ci", "request_id": identity, "attempt": 1}])
        invoke.assert_not_called()

    def test_exact_adapter_outcomes_are_never_replaced(self):
        for workflow, expected in (("ci", None), ("rejected", "not_dispatched")):
            with self.subTest(outcome=expected):
                identity = request_id(self.receipt["publication_id"], SHA, [workflow])
                payload = runs() if expected is None else {
                    "outcome": expected, "request_id": identity, "attempt": 1,
                    "reason_code": "provider_rejected"}
                ctx = self.context(payload)
                result = self.request(ctx, workflows=[workflow])
                with patch("mizu.vcs.invoke") as invoke:
                    replay = self.request(ctx, workflows=[workflow])
                invoke.assert_not_called()
                self.assertEqual(replay, {**result, "replayed": True})
                self.assertNotIn("possibly_duplicate_spend", replay)

    def test_invalid_marker_or_existing_outcome_cannot_be_reconciled(self):
        store, identity, marker = self.pending_marker()
        marker_path = store._path(identity, "dispatch")
        for changes in ({"dispatched_at": "2026-10-20T00:00:00"},
                        {"request_id": "0" * 64}, {"attempt": True},
                        {"possibly_duplicate_spend": True}, {"extra": 1}):
            with self.subTest(changes=changes), patch("mizu.vcs.invoke") as invoke:
                marker_path.write_text(json.dumps({**marker, **changes}))
                with self.assertRaises(Denied):
                    self.request(self.context(runs()))
                invoke.assert_not_called()
        marker_path.write_text(json.dumps(marker))
        outcome_path = store._path(identity, "request")
        for raw in ('{', json.dumps({"outcome": "unknown"})):
            outcome_path.write_text(raw)
            with patch("mizu.vcs.invoke") as invoke:
                with self.assertRaises(Denied):
                    self.request(self.context(runs()))
                invoke.assert_not_called()
            self.assertEqual(outcome_path.read_text(), raw)

    def test_legacy_unknown_validation_binds_marker_bound_reason_time_and_duplicate_flag(self):
        store, identity, marker = self.pending_marker()
        result = self.legacy_unknown(store, identity, marker)
        outcome_path = store._path(identity, "request")
        for changes in ({"dispatch_digest": "0" * 64}, {"unknown_after_seconds": True},
                        {"unknown_after_seconds": 86401}, {"unknown_after_seconds": 0},
                        {"requested_at": "2026-10-20T23:59:59+00:00"},
                        {"requested_at": "2026-10-21T00:00:00"},
                        {"reason_code": "provider_rejected"}, {"runs": runs()["runs"]},
                        {"possibly_duplicate_spend": True}):
            with self.subTest(changes=changes):
                outcome_path.write_text(json.dumps({**result, **changes}))
                with self.assertRaises(Denied):
                    store.outcome(identity)
                self.assertEqual(store.daily()["days"][0]["items"][0]["state"], "unresolved")
        outcome_path.write_text(json.dumps(result))
        store._path(identity, "dispatch").write_text(json.dumps(
            {**marker, "dispatched_at": "2026-10-19T00:00:00+00:00"}))
        with self.assertRaises(Denied):
            store.outcome(identity)

    def test_legacy_unknown_resolution_is_immutable_and_bound_to_both_records(self):
        for attempt, outcome in ((1, "runs"), (2, "not_dispatched")):
            with self.subTest(outcome=outcome):
                store, identity, marker = self.pending_marker(
                    attempt=attempt, **({"possibly_duplicate_spend": True} if attempt == 2 else {}))
                legacy = self.legacy_unknown(store, identity, marker)
                original = store._path(identity, "request").read_bytes()
                self.assertIsNone(store.outcome(identity))
                row = next(row for row in store.page()["items"] if row["request_id"] == identity)
                self.assertEqual(row["state"], "unresolved")
                unknown = {"outcome": "unknown", "request_id": identity, "attempt": attempt}
                observed = self.request(self.context(unknown), attempt=attempt)
                self.assertEqual(observed["outcomes"][0]["outcome"], "unknown")
                self.assertFalse(store._path(identity, "resolution").exists())
                with self.assertRaisesRegex(Denied, "preceding"):
                    self.request(self.context(runs()), attempt=attempt + 1)
                payload = {"request_id": identity, "attempt": attempt}
                payload.update(runs() if outcome == "runs" else
                               {"outcome": outcome, "reason_code": "pre_dispatch_refusal"})
                with patch("mizu.runtime._vcs.request_runs_via") as dispatch:
                    result = self.request(self.context(payload), attempt=attempt)
                dispatch.assert_not_called()
                self.assertEqual(store._path(identity, "request").read_bytes(), original)
                self.assertEqual(store.dispatched(identity), marker)
                effective = store.outcome(identity)
                self.assertEqual(effective["runs"], result["runs"])
                sidecar_path = store._path(identity, "resolution")
                sidecar = read_json(sidecar_path)
                self.assertEqual(sidecar["dispatch_digest"], digest(canonical(marker)))
                self.assertEqual(sidecar["legacy_outcome_digest"], digest(canonical(legacy)))
                with self.assertRaisesRegex(Denied, "Immutable object conflict"):
                    store._write(identity, "resolution", {**sidecar, "dispatch_digest": "0" * 64})
                expected = "resolved" if outcome == "runs" else "not_dispatched"
                day_row = next(row for day in store.daily()["days"] for row in day["items"]
                               if row["request_id"] == identity)
                self.assertEqual(day_row["state"], expected)
                row = next(row for row in store.page()["items"] if row["request_id"] == identity)
                self.assertEqual(row["state"], expected)
                self.assertEqual(row["possibly_duplicate_spend"], attempt == 2)
                for changes in ({"dispatch_digest": "0" * 64},
                                {"legacy_outcome_digest": "0" * 64},
                                {"outcome": legacy}, {"extra": 1},
                                {"outcome": {**effective, "sha": OTHER_SHA}},
                                {"outcome": {**effective, "possibly_duplicate_spend": 1}},
                                {"outcome": {**effective, "possibly_duplicate_spend": not (attempt == 2)}}):
                    sidecar_path.write_text(json.dumps({**sidecar, **changes}))
                    with self.assertRaises(Denied):
                        store.outcome(identity)
                    row = next(row for row in store.page()["items"] if row["request_id"] == identity)
                    self.assertEqual(row["state"], "unresolved")
                sidecar_path.write_text(json.dumps(sidecar))
                with patch("mizu.vcs.invoke") as invoke:
                    self.assertTrue(self.request(self.context({}), attempt=attempt)["replayed"])
                invoke.assert_not_called()
                if attempt == 2:
                    # Only attempt 2 exists; the missing first attempt still
                    # blocks the third even though the second is clean.
                    with patch("mizu.vcs.invoke") as invoke, \
                            patch("mizu.runtime._vcs.request_runs_via") as dispatch:
                        with self.assertRaisesRegex(Denied, "preceding"):
                            self.request(self.context(runs()), attempt=3)
                        dispatch.assert_not_called()
                    invoke.assert_not_called()
                    self.assertIsNone(store.dispatched(
                        request_id(self.receipt["publication_id"], SHA, ["ci"], 3)))

    def test_legacy_chain_retains_risk_until_exact_prior_no_spend_reconciliation(self):
        # Every preceding exact attempt must prove no spend. An unresolved first
        # attempt blocks the third even when the immediate predecessor is clean;
        # only a validated no-spend reconciliation of the whole chain clears it.
        # Risk metadata never authorizes dispatch.
        for resolution in ("not_dispatched", "runs"):
            with self.subTest(resolution=resolution):
                # Isolate subtests: identical create-only retries are safe, so a
                # leaked prior iteration would otherwise be reused.
                probe = CiRequests(self.project.root)
                if probe.root.exists():
                    for path in list(probe.root.iterdir()):
                        if path.is_dir():
                            for child in list(path.iterdir()):
                                try:
                                    child.unlink()
                                except OSError:
                                    pass
                            try:
                                path.rmdir()
                            except OSError:
                                pass
                        else:
                            try:
                                path.unlink()
                            except OSError:
                                pass
                store, first_id, first = self.pending_marker()
                self.legacy_unknown(store, first_id, first)
                _, second_id, second = self.pending_marker(attempt=2, possibly_duplicate_spend=True)
                no_spend = {key: value for key, value in second.items() if key != "dispatched_at"}
                no_spend.update(outcome="not_dispatched", reason_code="provider_rejected",
                                runs=[], requested_at="2026-10-21T00:00:00+00:00")
                store.record_outcome(second_id, no_spend)
                historical = {path: path.read_bytes() for path in store.root.iterdir()
                              if path.name != ci_requests.SEEK_DIR}

                # The third attempt cannot spend while the first is unresolved,
                # even though the second is a clean no-spend.
                third_id = request_id(self.receipt["publication_id"], SHA, ["ci"], 3)
                with patch("mizu.vcs.invoke") as invoke, \
                        patch("mizu.runtime._vcs.request_runs_via") as dispatch:
                    with self.assertRaisesRegex(Denied, "preceding"):
                        self.request(self.context(runs()), attempt=3)
                    dispatch.assert_not_called()
                invoke.assert_not_called()
                self.assertIsNone(store.dispatched(third_id))
                for path, raw in historical.items():
                    self.assertEqual(path.read_bytes(), raw)

                # Reconcile the legacy timeout-unknown through its sidecar.
                payload = {"request_id": first_id, "attempt": 1}
                payload.update(runs() if resolution == "runs" else
                               {"outcome": resolution, "reason_code": "provider_rejected"})
                with patch("mizu.runtime._vcs.request_runs_via") as dispatch:
                    self.request(self.context(payload))
                dispatch.assert_not_called()
                for path, raw in historical.items():
                    self.assertEqual(path.read_bytes(), raw)

                if resolution == "not_dispatched":
                    # The whole chain now proves no spend, so the third attempt
                    # is eligible and carries no residual risk.
                    payload = {"outcome": "not_dispatched", "request_id": third_id,
                               "attempt": 3, "reason_code": "provider_rejected"}
                    result = self.request(self.context(payload), attempt=3)
                    self.assertFalse(result.get("possibly_duplicate_spend", False))
                    self.assertFalse(store.dispatched(third_id).get("possibly_duplicate_spend", False))
                    self.assertFalse(store.outcome(third_id).get("possibly_duplicate_spend", False))
                    ctx = self.context(runs())
                    fourth = self.request(ctx, attempt=4)
                    fourth_id = fourth["request_id"]
                    evidence = list(ctx.run_dir.glob("vcs-request/*.json"))
                    self.assertEqual(len(evidence), 1)
                    for record in (fourth, store.dispatched(fourth_id), store.outcome(fourth_id),
                                   ctx.ci_request_summary()["requests"][0], read_json(evidence[0])):
                        self.assertFalse(record.get("possibly_duplicate_spend", False))
                else:
                    # A reconciled run still blocks every later attempt, even
                    # when the immediate predecessor is clean.
                    with patch("mizu.vcs.invoke") as invoke, \
                            patch("mizu.runtime._vcs.request_runs_via") as dispatch:
                        with self.assertRaisesRegex(Denied, "preceding"):
                            self.request(self.context(runs()), attempt=3)
                        with self.assertRaisesRegex(Denied, "preceding"):
                            self.request(self.context(runs()), attempt=4)
                        dispatch.assert_not_called()
                    invoke.assert_not_called()
                    self.assertIsNone(store.dispatched(third_id))
                for path in store.root.iterdir():
                    if path.is_dir():
                        for child in path.iterdir():
                            child.unlink()
                        path.rmdir()
                    else:
                        path.unlink()

    def test_attempt_three_requires_every_prior_no_spend(self):
        # Attempt 3 checks attempts 1 and 2; any run, unknown, missing, corrupt
        # or over-budget history refuses spend without invoking the adapter.
        publication = self.receipt["publication_id"]
        # Healthy chain: 1 and 2 both prove no spend, so 3 is eligible.
        first = request_id(publication, SHA, ["ci"])
        second = request_id(publication, SHA, ["ci"], 2)
        third = request_id(publication, SHA, ["ci"], 3)
        store = CiRequests(self.project.root)
        for identity, attempt in ((first, 1), (second, 2)):
            marker = {"request_id": identity, "publication_id": publication,
                      "sha": SHA, "workflows": ["ci"],
                      "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": attempt}
            if attempt == 2:
                marker["possibly_duplicate_spend"] = True
            store.mark_dispatch(identity, marker)
            record = {key: value for key, value in marker.items() if key != "dispatched_at"}
            record.update(outcome="not_dispatched", reason_code="provider_rejected",
                          runs=[], requested_at="2026-10-21T00:00:00+00:00")
            store.record_outcome(identity, record)
        payload = {"outcome": "not_dispatched", "request_id": third,
                   "attempt": 3, "reason_code": "provider_rejected"}
        self.assertFalse(store.prior_spend_possible(publication, SHA, "ci", 3))
        result = self.request(self.context(payload), attempt=3)
        self.assertEqual(result["outcome"], "not_dispatched")
        # Corrupt, missing, unknown and run histories all refuse attempt 4.
        fourth = request_id(publication, SHA, ["ci"], 4)
        store._path(first, "request").write_text("{not json")
        for attempt, reason in ((4, "corrupt"),):
            with self.subTest(problem=reason):
                with patch("mizu.vcs.invoke") as invoke, \
                        patch("mizu.runtime._vcs.request_runs_via") as dispatch:
                    with self.assertRaisesRegex(Denied, "preceding"):
                        self.request(self.context(runs()), attempt=attempt)
                    dispatch.assert_not_called()
                invoke.assert_not_called()
                self.assertIsNone(store.dispatched(fourth))
        store._path(first, "request").unlink()
        store._path(first, "dispatch").unlink()
        with patch("mizu.vcs.invoke") as invoke, \
                patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context(runs()), attempt=4)
            dispatch.assert_not_called()
        invoke.assert_not_called()
        self.assertIsNone(store.dispatched(fourth))
        # Over-budget history also refuses: with only one prior readable the
        # chain cannot prove that every earlier attempt spent nothing.
        policy = dataclasses.replace(self.config.ci_requests, record_limit=1)
        self.assertTrue(CiRequests(self.project.root, policy).prior_spend_possible(
            publication, SHA, "ci", 3))
        limited = CiRequests(self.project.root, policy)
        with self.assertRaisesRegex(Denied, "preceding"):
            limited.require_all_prior_not_dispatched(publication, SHA, "ci", 3)

    def test_incomplete_unreadable_or_bounded_prior_history_never_clears_risk(self):
        store, first_id, first = self.pending_marker()
        _, second_id, second = self.pending_marker(attempt=2, possibly_duplicate_spend=True)
        no_spend = {key: value for key, value in second.items() if key != "dispatched_at"}
        no_spend.update(outcome="not_dispatched", reason_code="provider_rejected",
                        runs=[], requested_at="2026-10-21T00:00:00+00:00")
        store.record_outcome(second_id, no_spend)
        first_no_spend = {**no_spend, "request_id": first_id, "attempt": 1}
        first_no_spend.pop("possibly_duplicate_spend")
        for problem in ("missing", "unreadable", "invalid", "bounded"):
            with self.subTest(problem=problem):
                path = store._path(first_id, "request")
                if problem == "missing":
                    store._path(first_id, "dispatch").unlink()
                else:
                    store._path(first_id, "dispatch").write_text(json.dumps(first))
                    path.write_text("invalid json" if problem == "unreadable" else json.dumps(
                        {**first_no_spend, **({"sha": OTHER_SHA} if problem == "invalid" else {})}))
                policy = dataclasses.replace(self.config.ci_requests, record_limit=1) if problem == "bounded" else None
                self.assertTrue(CiRequests(self.project.root, policy).prior_spend_possible(
                    self.receipt["publication_id"], SHA, "ci", 3))

    def test_risky_dispatch_failure_is_visible_in_activity_before_outcome(self):
        # An unresolved first attempt blocks the third before any dispatch, so
        # no new marker, activity or adapter call is created. Risk metadata
        # never authorizes spend.
        store, first_id, first = self.pending_marker()
        self.legacy_unknown(store, first_id, first)
        # Also recover risk if an older writer already lost the predecessor's flag.
        _, second_id, marker = self.pending_marker(attempt=2)
        record = {key: value for key, value in marker.items() if key != "dispatched_at"}
        record.update(outcome="not_dispatched", reason_code="provider_rejected",
                      runs=[], requested_at="2026-10-21T00:00:00+00:00")
        store.record_outcome(second_id, record)
        third_id = request_id(self.receipt["publication_id"], SHA, ["ci"], 3)
        with patch("mizu.vcs.invoke") as invoke, \
                patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            ctx = self.context({"malformed": True})
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(ctx, attempt=3)
            dispatch.assert_not_called()
        invoke.assert_not_called()
        self.assertIsNone(store.dispatched(third_id))
        self.assertEqual(ctx.ci_request_summary()["total"], 0)

    def test_adapter_validates_each_exact_outcome_for_dispatch_and_reconciliation(self):
        publication = self.receipt["publication_id"]
        calls = [{"workflow": w, "request_id": request_id(publication, SHA, [w], 2), "attempt": 2}
                 for w in ("ci", "lint")]
        refused = {**calls[0], "outcome": "not_dispatched", "reason_code": "provider_rejected"}
        run = {**calls[1], "outcome": "run", "run": runs(workflow="lint")["runs"][0]}
        envelope = {"publication_id": publication, "sha": SHA}
        for method, op in ((vcs.request_runs_via, "request_runs"),
                           (vcs.reconcile_runs_via, "reconcile_runs")):
            with patch("mizu.vcs.invoke", return_value={**envelope, "outcomes": [run, refused]}) as invoke:
                result = method({"request_grant": True}, publication, SHA, calls)
            self.assertEqual(result, [refused, run])
            self.assertEqual(invoke.call_args.args[1], {**envelope, "op": op, "workflows": calls})
            for bad in (
                {**envelope, "sha": OTHER_SHA, "outcomes": [refused]},
                {**envelope, "publication_id": "0" * 64, "outcomes": [refused]},
                *({**envelope, "outcomes": rows} for rows in (
                    [refused, refused], [refused, None],
                    [refused, run, {**run, "request_id": "0" * 64}],
                    [{**refused, "request_id": "0" * 64}], [{**refused, "attempt": True}],
                    [{**refused, "attempt": 1}], [{**refused, "workflow": "lint"}],
                    [{**refused, "reason_code": ["provider_rejected"]}], [{**refused, "runs": []}],
                    [{**run, "run": {**run["run"], "head_sha": OTHER_SHA}}],
                    [{**run, "run": {**run["run"], "workflow": "ci"}}],
                    [{**run, "run": {**run["run"], "run_id": "\ud800"}}],
                )),
            ):
                with self.subTest(op=op, response=bad), patch("mizu.vcs.invoke", return_value=bad):
                    with self.assertRaises(Denied):
                        method({"request_grant": True}, publication, SHA, calls)

    def test_adapter_refuses_more_than_eight_workflows_before_invocation(self):
        publication = self.receipt["publication_id"]
        calls = [{"workflow": w, "request_id": request_id(publication, SHA, [w]), "attempt": 1}
                 for w in map(str, range(9))]
        with patch("mizu.vcs.invoke") as invoke, self.assertRaises(Denied):
            vcs.request_runs_via({"request_grant": True}, publication, SHA, calls)
        invoke.assert_not_called()

    def test_typed_ci_diagnostic_is_bounded_configurable_and_untrusted(self):
        publication = self.receipt["publication_id"]
        call = {"workflow": "ci", "request_id": request_id(publication, SHA, ["ci"]), "attempt": 1}
        response = {"publication_id": publication, "sha": SHA, "outcomes": [
            {**call, "outcome": "not_dispatched", "reason_code": "provider_rejected",
             "diagnostic": "abcdefgh"}]}
        with patch("mizu.vcs.invoke", return_value=response):
            result, = vcs.request_runs_via({"request_grant": True, "diagnostic_bytes": 4}, publication, SHA, [call])
            hidden, = vcs.request_runs_via({"request_grant": True, "diagnostic_bytes": 0}, publication, SHA, [call])
        self.assertEqual(result["diagnostic"],
                         "\nAdapter diagnostic (external-untrusted; VCS; tail capped at 4 bytes):\nefgh")
        self.assertNotIn("diagnostic", hidden)
        response["outcomes"][0]["diagnostic"] = ["bad"]
        with patch("mizu.vcs.invoke", return_value=response), self.assertRaisesRegex(Denied, "diagnostic"):
            vcs.request_runs_via({"request_grant": True, "diagnostic_bytes": 8}, publication, SHA, [call])

    def test_no_dispatch_diagnostic_persists_for_exact_replay(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        payload = {"outcome": "not_dispatched", "request_id": identity, "attempt": 1,
                   "reason_code": "provider_rejected", "diagnostic": "abcdefgh"}
        first = self.request(self.context(payload, diagnostic_bytes=4))
        expected = "\nAdapter diagnostic (external-untrusted; VCS; tail capped at 4 bytes):\nefgh"
        self.assertEqual(first["diagnostic"], expected)
        self.assertEqual(CiRequests(self.project.root).outcome(identity)["diagnostic"], expected)
        with patch("mizu.runtime._vcs.request_runs_via",
                   side_effect=AssertionError("terminal replay cannot call the adapter")):
            replay = self.request(self.context(runs()))
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["diagnostic"], expected)

    def test_maximum_control_diagnostic_roundtrips_with_worst_case_escaping(self):
        store, identity, marker = self.pending_marker()
        record = {key: value for key, value in marker.items() if key != "dispatched_at"}
        diagnostic = adapter_text_diagnostic("\x01" * 8192, source="VCS", maximum_bytes=8192)
        record.update(outcome="not_dispatched", reason_code="pre_dispatch_refusal", runs=[],
                      requested_at="2026-10-21T00:00:00+00:00", diagnostic=diagnostic)
        store.record_outcome(identity, record)
        stored = store.outcome(identity)
        self.assertEqual(stored["diagnostic"], diagnostic)
        self.assertGreater(store._path(identity, "request").stat().st_size, RECORD_BYTES)
        self.assertLessEqual(store._path(identity, "request").stat().st_size,
                             CI_DIAGNOSTIC_RECORD_BYTES)

    def test_maximum_control_diagnostic_roundtrips_in_legacy_resolution_sidecar(self):
        store, identity, marker = self.pending_marker()
        self.legacy_unknown(store, identity, marker)
        record = {key: value for key, value in marker.items() if key != "dispatched_at"}
        diagnostic = adapter_text_diagnostic("\x01" * 8192, source="VCS", maximum_bytes=8192)
        record.update(outcome="not_dispatched", reason_code="provider_rejected", runs=[],
                      requested_at="2026-10-21T00:00:00+00:00", diagnostic=diagnostic)
        store.resolve(identity, record)
        stored = store.outcome(identity)
        self.assertEqual(stored["diagnostic"], diagnostic)
        self.assertGreater(store._path(identity, "resolution").stat().st_size, RECORD_BYTES)
        self.assertLessEqual(store._path(identity, "resolution").stat().st_size,
                             CI_DIAGNOSTIC_RECORD_BYTES)

    def test_terminal_no_dispatch_is_durable_and_replays_without_a_provider_call(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        payload = {"outcome": "not_dispatched", "request_id": identity, "attempt": 1,
                   "reason_code": "pre_dispatch_refusal"}
        ctx = self.context(payload)
        first = self.request(ctx)
        self.assertEqual(first["outcome"], "not_dispatched")
        self.assertEqual(first["reason_code"], "pre_dispatch_refusal")
        self.assertEqual(first["runs"], [])
        stored = CiRequests(self.project.root).outcome(identity)
        self.assertEqual(stored["outcome"], "not_dispatched")
        row = CiRequests(self.project.root).daily()["days"][0]["items"][0]
        self.assertEqual((row["state"], row["attempt"], row["reason_code"]),
                         ("not_dispatched", 1, "pre_dispatch_refusal"))
        activity = ctx.ci_request_summary()["requests"][0]
        self.assertEqual((activity["state"], activity["attempt"], activity["reason_code"]),
                         ("not_dispatched", 1, "pre_dispatch_refusal"))
        with patch("mizu.runtime._vcs.request_runs_via",
                   side_effect=AssertionError("terminal replay cannot call the adapter")):
            again = self.request(self.context(runs()))
        self.assertTrue(again["replayed"])
        self.assertEqual(again["request_id"], identity)

    def test_malformed_no_dispatch_echo_stays_unresolved_and_blocks_later_attempts(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        bad = {"outcome": "not_dispatched", "request_id": "0" * 64, "attempt": 1,
               "reason_code": "provider_rejected"}
        with self.assertRaises(Denied):
            self.request(self.context(bad))
        self.assertEqual(CiRequests(self.project.root).daily()["days"][0]["items"][0]["state"],
                         "unresolved")
        with self.assertRaises(Denied):
            self.request(self.context(runs()), attempt=2)
        self.assertIsNotNone(CiRequests(self.project.root).dispatched(identity))
        self.assertIsNone(CiRequests(self.project.root).dispatched(
            request_id(self.receipt["publication_id"], SHA, ["ci"], 2)))

    def test_next_attempt_requires_exact_previous_no_dispatch_and_is_independently_idempotent(self):
        with self.assertRaises(Denied):
            self.request(self.context(runs()), attempt=2)
        no_spend_id = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.assertIsNone(CiRequests(self.project.root).dispatched(no_spend_id))
        self.request(self.context({"outcome": "not_dispatched", "request_id": no_spend_id,
                                  "attempt": 1, "reason_code": "provider_rejected"}))
        second_id = request_id(self.receipt["publication_id"], SHA, ["ci"], 2)
        second = self.request(self.context(runs()), attempt=2)
        self.assertEqual(second["request_id"], second_id)
        self.assertEqual(second["attempt"], 2)
        rows = [row for day in CiRequests(self.project.root).daily()["days"]
                for row in day["items"]]
        self.assertEqual({(row["attempt"], row["state"]) for row in rows},
                         {(1, "not_dispatched"), (2, "resolved")})
        self.assertTrue(self.request(self.context(runs()), attempt=2)["replayed"])
        with self.assertRaises(Denied):
            self.request(self.context(runs()), attempt=3)

    def test_handoff_refuses_new_covered_wait_before_dispatch(self):
        item = self.covered_item()
        ctx = self.context(runs(), poll_enabled=True)
        (self.project.root / "smoke-ownership.json").touch()
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            with self.assertRaisesRegex(Denied, "Smoke ownership marker"):
                self.request_covered(ctx, [item])
            dispatch.assert_not_called()
        self.assertFalse(self.request(ctx)["replayed"])

    def test_no_dispatch_leaves_covered_items_unchanged(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        item = self.covered_item()
        ctx = self.context({"outcome": "not_dispatched", "request_id": identity,
                            "attempt": 1, "reason_code": "pre_dispatch_refusal"},
                           poll_enabled=True)
        out = self.request_covered(ctx, [item])
        self.assertEqual(out["coverage"]["not_applied"], [item["id"]])
        self.assertEqual(self.project.work_items.get(item["id"])["status"], "open")

    def test_a_run_at_another_commit_is_refused_and_never_recorded(self):
        ctx = self.context(runs(head_sha=OTHER_SHA))
        with self.assertRaises(Denied):
            self.request(ctx)
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.assertIsNone(CiRequests(self.project.root).outcome(identity))
        # The dispatch marker survives: the outcome is uncertain, so a second
        # request is refused instead of spending a second run.
        self.assertIsNotNone(CiRequests(self.project.root).dispatched(identity))

    def test_a_recorded_request_replays_instead_of_spending_a_second_run(self):
        ctx = self.context(runs())
        first = self.request(ctx)
        second = self.request(ctx)
        self.assertTrue(second["replayed"])
        self.assertEqual(second["request_id"], first["request_id"])
        self.assertEqual(second["runs"], first["runs"])

    def test_replay_rejects_a_stored_run_bound_to_another_sha_without_redispatch(self):
        self.request(self.context(runs()))
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        store = CiRequests(self.project.root)
        path = store.root / f"{identity}.request.json"
        record = read_json(path)
        record["runs"][0]["head_sha"] = OTHER_SHA
        path.write_text(json.dumps(record), encoding="utf-8")

        with self.assertRaises(Denied):
            store.outcome(identity)
        item = store.daily()["days"][0]["items"][0]
        self.assertEqual(item["state"], "unresolved")
        self.assertEqual(item["runs"], [])
        with patch("mizu.runtime._vcs.request_runs_via",
                   side_effect=AssertionError("an existing dispatch must not be retried")):
            with self.assertRaises(Denied):
                self.request(self.context(runs()))

    def test_replay_rejects_coverage_not_bound_by_its_dispatch_marker(self):
        ctx = self.context(runs(), poll_enabled=True)
        recorded_item = self.covered_item("recorded")
        other_item = self.covered_item("other")
        self.request_covered(ctx, [recorded_item])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        store = CiRequests(self.project.root)
        path = store.root / f"{identity}.request.json"
        record = read_json(path)
        record["covered"][0]["id"] = other_item["id"]
        path.write_text(json.dumps(record), encoding="utf-8")

        with patch("mizu.runtime._vcs.request_runs_via",
                   side_effect=AssertionError("an existing dispatch must not be retried")):
            with self.assertRaises(Denied):
                self.request_covered(self.context(runs(), poll_enabled=True), [other_item])
        self.assertEqual(self.project.work_items.get(other_item["id"])["status"], "open")
        item = store.daily()["days"][0]["items"][0]
        self.assertEqual(item["state"], "unresolved")
        self.assertEqual(item["runs"], [])

    def test_an_unresolved_dispatch_is_never_retried_blindly(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        CiRequests(self.project.root).mark_dispatch(
            identity, {"request_id": identity, "sha": SHA, "workflows": ["ci"]})
        ctx = self.context(runs())
        with self.assertRaises(Denied):
            self.request(ctx)
        with self.assertRaises(Denied):
            CiRequests(self.project.root).outcome(identity)

    def test_the_provider_grant_is_required(self):
        ctx = self.context(runs(), request_grant=False)
        with self.assertRaises(Denied):
            self.request(ctx)

    def test_an_unpublished_target_is_refused(self):
        ctx = self.context(runs())
        with self.assertRaises(Denied):
            ctx.handle("vcs_request", {"publication_id": "0" * 64, "workflows": ["ci"]})

    def test_missing_workflow_stays_unknown_and_only_it_is_reconciled(self):
        store = CiRequests(self.project.root)
        first = self.request(self.context(runs()), workflows=("ci", "lint"))
        self.assertEqual([r["outcome"] for r in first["outcomes"]], ["run", "unknown"])
        unknown = first["outcomes"][1]
        self.assertIsNone(store.outcome(unknown["request_id"]))
        self.assertIsNotNone(store.dispatched(unknown["request_id"]))
        with patch("mizu.vcs.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context({}), workflows=("lint",), attempt=2)
            with self.assertRaisesRegex(Denied, "separately"):
                self.request(self.context({}), workflows=("lint", "new"))
        invoke.assert_not_called()
        with patch("mizu.vcs.invoke", wraps=vcs.invoke) as invoke:
            replay = self.request(self.context(runs(workflow="lint")), workflows=("lint", "ci"))
        self.assertTrue(replay["replayed"])
        self.assertEqual(invoke.call_args.args[1]["op"], "reconcile_runs")
        self.assertEqual(invoke.call_args.args[1]["workflows"], [
            {key: unknown[key] for key in ("request_id", "attempt", "workflow")}])
        self.assertEqual([r["outcome"] for r in replay["outcomes"]], ["run", "run"])
        self.assertEqual(replay["request_id"], first["request_id"])
        with patch("mizu.vcs.invoke") as invoke:
            self.assertEqual(self.request(self.context({}), workflows=("ci", "lint")), replay)
        invoke.assert_not_called()

    def test_legacy_batch_reconciles_per_workflow_then_retries_only_refusal(self):
        # A pre-upgrade three-workflow marker has no singleton proofs. Its exact
        # replay must observe (never dispatch) each workflow, persist
        # digest-bound per-workflow resolutions without rewriting the immutable
        # marker, leave missing/unknown/corrupt workflows unresolved, and allow
        # a later retry of only the refused workflow.
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "docs", "lint"]
        batch = request_id(publication, SHA, workflows)
        marker = {"request_id": batch, "publication_id": publication, "sha": SHA,
                  "workflows": workflows, "dispatched_at": "2026-10-20T00:00:00+00:00"}
        store.mark_dispatch(batch, marker)
        legacy_bytes = store._path(batch, "dispatch").read_bytes()
        expected_digest = digest(canonical(marker))

        def singleton(workflow):
            return request_id(publication, SHA, [workflow])

        # A same-attempt subset and a next attempt cannot spend before recovery.
        ctx = self.context({})
        with patch("mizu.vcs.run") as adapter:
            with self.assertRaisesRegex(Denied, "overlapping"):
                self.request(ctx)
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(ctx, attempt=2)
            adapter.assert_not_called()
        for workflow in workflows:
            self.assertIsNone(store.dispatched(singleton(workflow)))

        # Exact replay reconciles two runs plus one typed refusal in one
        # observation-only query; no dispatch occurs.
        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/ci"}
        lint_run = {"workflow": "lint", "run_id": "run-lint",
                    "head_sha": SHA, "url": "https://ci.invalid/lint"}
        envelope = {
            "publication_id": publication, "sha": SHA, "outcomes": [
                {"workflow": "ci", "request_id": batch,
                 "attempt": 1, "outcome": "run", "run": ci_run},
                {"workflow": "docs", "request_id": batch,
                 "attempt": 1, "outcome": "not_dispatched",
                 "reason_code": "provider_rejected"},
                {"workflow": "lint", "request_id": batch,
                 "attempt": 1, "outcome": "run", "run": lint_run},
            ]}
        expected_pending = [{"workflow": workflow, "request_id": batch, "attempt": 1}
                            for workflow in workflows]
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch, \
                patch("mizu.vcs.invoke", wraps=vcs.invoke) as invoke:
            result = self.request(self.context(envelope), workflows=workflows)
            dispatch.assert_not_called()
        self.assertEqual(invoke.call_args.args[1], {
            "op": "reconcile_runs", "publication_id": publication,
            "sha": SHA, "workflows": expected_pending})
        self.assertTrue(result["replayed"])
        self.assertEqual(result["request_id"], batch)
        self.assertEqual(sorted(result["workflows"]), workflows)
        self.assertEqual({row["workflow"]: row["outcome"] for row in result["outcomes"]},
                         {"ci": "run", "lint": "run", "docs": "not_dispatched"})
        self.assertEqual({run["workflow"]: run for run in result["runs"]},
                         {"ci": ci_run, "lint": lint_run})
        # The legacy marker is untouched; the batch itself stays unresolved
        # while each workflow now has a digest-bound singleton proof.
        self.assertEqual(store._path(batch, "dispatch").read_bytes(), legacy_bytes)
        self.assertIsNone(store.outcome(batch))
        for workflow, run in (("ci", ci_run), ("lint", lint_run)):
            outcome = store.outcome(singleton(workflow))
            self.assertEqual(outcome["runs"], [run])
            self.assertEqual(outcome["batch_id"], batch)
            self.assertEqual(outcome["batch_dispatch_digest"], expected_digest)
            singleton_marker = store.dispatched(singleton(workflow))
            self.assertEqual(singleton_marker["batch_id"], batch)
            self.assertEqual(singleton_marker["batch_dispatch_digest"], expected_digest)
            self.assertEqual(singleton_marker["dispatched_at"], marker["dispatched_at"])
        refused = store.outcome(singleton("docs"))
        self.assertEqual((refused["outcome"], refused["reason_code"], refused["runs"]),
                         ("not_dispatched", "provider_rejected", []))
        self.assertEqual(refused["batch_id"], batch)
        self.assertEqual(refused["batch_dispatch_digest"], expected_digest)
        self.assertEqual(store.dispatched(singleton("docs"))["batch_dispatch_digest"],
                         expected_digest)
        # An exact replay with every workflow resolved needs no adapter call.
        with patch("mizu.vcs.invoke") as invoke:
            again = self.request(self.context({}), workflows=workflows)
            self.assertEqual(again["runs"], result["runs"])
            self.assertTrue(again["replayed"])
        invoke.assert_not_called()

        # A changed or deleted source marker refuses the proofs that bind to it,
        # and so refuses the retry the not_dispatched proof would otherwise allow.
        legacy_path = store._path(batch, "dispatch")
        good_bytes = legacy_path.read_bytes()
        legacy_path.write_text(json.dumps({**marker, "dispatched_at": "2026-10-21T00:00:00+00:00"}))
        with self.assertRaises(Denied):
            store.outcome(singleton("docs"))
        with self.assertRaises(Denied):
            store.dispatched(singleton("docs"))
        with self.assertRaises(Denied):
            store.outcome(singleton("ci"))
        with patch("mizu.vcs.invoke") as invoke, \
                patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context(runs(workflow="docs")),
                             workflows=["docs"], attempt=2)
            dispatch.assert_not_called()
        invoke.assert_not_called()
        legacy_path.unlink()
        with self.assertRaises(Denied):
            store.outcome(singleton("docs"))
        with self.assertRaises(Denied):
            store.dispatched(singleton("ci"))
        with patch("mizu.vcs.invoke") as invoke, \
                patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context(runs(workflow="docs")),
                             workflows=["docs"], attempt=2)
            dispatch.assert_not_called()
        invoke.assert_not_called()
        legacy_path.write_bytes(good_bytes)
        self.assertEqual(store.outcome(singleton("docs"))["outcome"], "not_dispatched")
        self.assertEqual(store._path(batch, "dispatch").read_bytes(), legacy_bytes)

        # Only the refused workflow may be retried; the two runs are preserved
        # and successful siblings are never resent, even together.
        with patch("mizu.vcs.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context(runs(workflow="ci")), workflows=["ci"], attempt=2)
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context(runs(workflow="lint")), workflows=["lint"], attempt=2)
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context(runs(workflow="ci")),
                             workflows=["ci", "docs"], attempt=2)
        invoke.assert_not_called()
        self.assertIsNone(store.dispatched(request_id(publication, SHA, ["ci"], 2)))
        retry_run = {"workflow": "docs", "run_id": "run-docs-2",
                     "head_sha": SHA, "url": "https://ci.invalid/docs-2"}
        retry_id = request_id(publication, SHA, ["docs"], 2)
        with patch("mizu.runtime._vcs.reconcile_runs_via") as reconcile, \
                patch("mizu.vcs.invoke", wraps=vcs.invoke) as invoke:
            retried = self.request(self.context({"runs": [retry_run]}),
                                   workflows=["docs"], attempt=2)
            reconcile.assert_not_called()
        self.assertEqual(invoke.call_args.args[1]["op"], "request_runs")
        self.assertEqual(invoke.call_args.args[1]["workflows"],
                         [{"workflow": "docs", "request_id": retry_id, "attempt": 2}])
        self.assertEqual(retried["request_id"], retry_id)
        self.assertEqual(retried["runs"], [retry_run])
        self.assertIsNotNone(store.outcome(singleton("ci")))
        self.assertEqual(store.outcome(singleton("ci"))["runs"], [ci_run])
        self.assertEqual(store.outcome(singleton("lint"))["runs"], [lint_run])
        self.assertEqual(store.outcome(retry_id)["runs"], [retry_run])

    def test_legacy_batch_missing_unknown_or_corrupt_stays_unresolved(self):
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]
        batch = request_id(publication, SHA, workflows)
        marker = {"request_id": batch, "publication_id": publication, "sha": SHA,
                  "workflows": workflows, "dispatched_at": "2026-10-20T00:00:00+00:00"}
        store.mark_dispatch(batch, marker)
        legacy_bytes = store._path(batch, "dispatch").read_bytes()

        def singleton(workflow):
            return request_id(publication, SHA, [workflow])

        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/1"}
        expected_digest = digest(canonical(marker))
        # Short reply: lint is omitted and stays unknown. The adapter sees only
        # the original batch id, once per workflow.
        envelope = {"publication_id": publication, "sha": SHA, "outcomes": [
            {"workflow": "ci", "request_id": batch,
             "attempt": 1, "outcome": "run", "run": ci_run}]}
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch, \
                patch("mizu.vcs.invoke", wraps=vcs.invoke) as invoke:
            result = self.request(self.context(envelope), workflows=workflows)
            dispatch.assert_not_called()
        self.assertEqual(invoke.call_args.args[1], {
            "op": "reconcile_runs", "publication_id": publication, "sha": SHA,
            "workflows": [{"workflow": workflow, "request_id": batch, "attempt": 1}
                          for workflow in workflows]})
        self.assertEqual(len(result["runs"]), 1)
        self.assertEqual(store.outcome(singleton("ci"))["runs"], [ci_run])
        self.assertEqual(store.outcome(singleton("ci"))["batch_dispatch_digest"], expected_digest)
        self.assertEqual(store.dispatched(singleton("ci"))["batch_dispatch_digest"], expected_digest)
        self.assertIsNone(store.outcome(singleton("lint")))
        self.assertIsNotNone(store.dispatched(singleton("lint")))
        self.assertEqual(store.dispatched(singleton("lint"))["batch_dispatch_digest"], expected_digest)
        self.assertEqual(store._path(batch, "dispatch").read_bytes(), legacy_bytes)
        self.assertIsNone(store.outcome(batch))
        with patch("mizu.vcs.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context(runs(workflow="lint")),
                             workflows=["lint"], attempt=2)
        invoke.assert_not_called()
        # An explicit unknown row also stays unresolved without a proof.
        unknown_envelope = {"publication_id": publication, "sha": SHA, "outcomes": [
            {"workflow": "lint", "request_id": batch,
             "attempt": 1, "outcome": "unknown"}]}
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch, \
                patch("mizu.vcs.invoke", wraps=vcs.invoke) as invoke:
            unknown_result = self.request(self.context(unknown_envelope), workflows=workflows)
            dispatch.assert_not_called()
        self.assertEqual(invoke.call_args.args[1]["workflows"],
                         [{"workflow": "lint", "request_id": batch, "attempt": 1}])
        self.assertIsNone(store.outcome(singleton("lint")))
        self.assertEqual(unknown_result["outcomes"][1]["outcome"], "unknown")
        self.assertEqual(store._path(batch, "dispatch").read_bytes(), legacy_bytes)
        with patch("mizu.vcs.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context(runs(workflow="lint")),
                             workflows=["lint"], attempt=2)
        invoke.assert_not_called()
        # A corrupt row never becomes a proof either; the failed observation
        # leaves the workflow unresolved without recording anything.
        corrupt = {"publication_id": publication, "sha": OTHER_SHA, "outcomes": [
            {"workflow": "lint", "request_id": batch,
             "attempt": 1, "outcome": "unknown"}]}
        with self.assertRaises(Denied):
            self.request(self.context(corrupt), workflows=workflows)
        self.assertIsNone(store.outcome(singleton("lint")))
        self.assertEqual(store._path(batch, "dispatch").read_bytes(), legacy_bytes)

    def test_resolved_legacy_batch_replays_without_per_workflow_split(self):
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]
        identity = request_id(publication, SHA, workflows)
        marker = {"request_id": identity, "publication_id": publication, "sha": SHA,
                  "workflows": workflows, "dispatched_at": "2026-10-20T00:00:00+00:00"}
        store.mark_dispatch(identity, marker)
        no_spend = {key: value for key, value in marker.items() if key != "dispatched_at"}
        store.resolve(identity, {**no_spend, "outcome": "not_dispatched", "reason_code": "provider_rejected",
                                 "requested_at": marker["dispatched_at"], "runs": []})
        ctx = self.context({})
        with patch("mizu.vcs.invoke") as invoke:
            self.assertTrue(self.request(ctx, workflows=workflows)["replayed"])
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(ctx, workflows=workflows, attempt=2)
        invoke.assert_not_called()

    def test_multi_workflow_reservation_recovers_after_partial_failure(self):
        # A write failure after the first singleton marker leaves a complete
        # intent; exact replay repairs it, while no adapter call occurs before
        # the reservation is complete.
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]

        def singleton(workflow):
            return request_id(publication, SHA, [workflow])

        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/1"}
        lint_run = {"workflow": "lint", "run_id": "run-lint",
                    "head_sha": SHA, "url": "https://ci.invalid/2"}
        import mizu.ci_requests as ci_module
        original = ci_module.write_json
        seen = []

        def faulty(path, value, *, exclusive=False):
            if exclusive and str(path).endswith(".dispatch.json"):
                seen.append(Path(path).name)
                if len(seen) == 2:
                    raise OSError("injected dispatch failure")
            return original(path, value, exclusive=exclusive)

        with patch("mizu.ci_requests.write_json", side_effect=faulty), \
                patch("mizu.vcs.run") as adapter:
            with self.assertRaises(OSError):
                self.request(self.context({"runs": [ci_run, lint_run]}),
                             workflows=workflows)
            adapter.assert_not_called()
        ci_id, lint_id = (singleton(workflow) for workflow in workflows)
        self.assertTrue(store._path(ci_id, "dispatch").exists())
        self.assertFalse(store._path(lint_id, "dispatch").exists())
        self.assertIsNone(store.outcome(ci_id))
        self.assertIsNone(store.outcome(lint_id))
        journal_path = store._reserve_path(publication)
        journal = read_json(journal_path)
        self.assertEqual(journal["batch"], request_id(publication, SHA, sorted(workflows), 1))
        self.assertEqual({marker["request_id"] for marker in journal["markers"]},
                         {ci_id, lint_id})
        entries, invalid = store._seek_read(publication)
        self.assertFalse(invalid)
        self.assertEqual({identity for identity, _ in entries}, {ci_id, lint_id})
        # The exact batch repairs the marker and dispatches after commit.
        result = self.request(self.context({"runs": [ci_run, lint_run]}),
                              workflows=workflows)
        self.assertEqual({run["workflow"]: run for run in result["runs"]},
                         {"ci": ci_run, "lint": lint_run})
        self.assertFalse(journal_path.exists())
        for workflow, run in (("ci", ci_run), ("lint", lint_run)):
            self.assertEqual(store.outcome(singleton(workflow))["runs"], [run])

    def test_pending_publication_reservation_blocks_other_batches(self):
        # Even a crash immediately after writing the complete intent, before
        # any marker/index update, blocks other requests until exact replay
        # recovers it. This prevents an overlapping batch from stealing a
        # singleton identity and making the original intent unrecoverable.
        if not hasattr(os, "fork"):
            self.skipTest("requires fork for os._exit crash simulation")
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]
        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/1"}
        lint_run = {"workflow": "lint", "run_id": "run-lint",
                    "head_sha": SHA, "url": "https://ci.invalid/2"}
        batch = request_id(publication, SHA, sorted(workflows), 1)
        identities = [request_id(publication, SHA, [workflow], 1)
                      for workflow in workflows]

        pid = os.fork()
        if pid == 0:
            try:
                import mizu.ci_requests as ci_module
                original = ci_module.write_json

                def crash_after_intent(path, value, *, exclusive=False):
                    result = original(path, value, exclusive=exclusive)
                    if str(path).endswith(".reserve.json"):
                        os._exit(91)
                    return result

                with patch("mizu.ci_requests.write_json", side_effect=crash_after_intent):
                    with patch("mizu.vcs.run",
                               side_effect=lambda *args, **kwargs: os._exit(99)):
                        self.request(self.context({"runs": [ci_run, lint_run]}),
                                     workflows=workflows)
            except Exception:
                os._exit(98)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), 91)
        journal_path = store._reserve_path(publication)
        self.assertEqual(read_json(journal_path)["batch"], batch)
        self.assertTrue(all(not store._path(identity, "dispatch").exists()
                            for identity in identities))

        with patch("mizu.vcs.run") as adapter:
            with self.assertRaisesRegex(Denied, "reservation is still pending"):
                self.request(self.context({"runs": [ci_run]}), workflows=("ci",))
        adapter.assert_not_called()

        result = self.request(self.context({"runs": [ci_run, lint_run]}),
                              workflows=workflows)
        self.assertEqual({run["workflow"]: run for run in result["runs"]},
                         {"ci": ci_run, "lint": lint_run})
        self.assertFalse(journal_path.exists())

    def test_crash_between_workflow_writes_recovers_on_exact_replay(self):
        # os._exit between per-workflow writes leaves ci without lint, an
        # uncommitted journal and a dangling index entry. The adapter never
        # runs. An exact replay must complete the same set and dispatch once,
        # never refuse the recoverable prefix.
        if not hasattr(os, "fork"):
            self.skipTest("requires fork for os._exit crash simulation")
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]
        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/1"}
        lint_run = {"workflow": "lint", "run_id": "run-lint",
                    "head_sha": SHA, "url": "https://ci.invalid/2"}
        batch = request_id(publication, SHA, sorted(workflows), 1)
        ci_id = request_id(publication, SHA, ["ci"], 1)
        lint_id = request_id(publication, SHA, ["lint"], 1)

        pid = os.fork()
        if pid == 0:
            # Child: crash immediately before the second dispatch write.
            try:
                import mizu.ci_requests as ci_module
                original = ci_module.write_json
                seen = []

                def faulty(path, value, *, exclusive=False):
                    if exclusive and str(path).endswith(".dispatch.json"):
                        seen.append(Path(path).name)
                        if len(seen) == 2:
                            os._exit(91)
                    return original(path, value, exclusive=exclusive)

                with patch("mizu.ci_requests.write_json", side_effect=faulty):
                    with patch("mizu.vcs.run",
                               side_effect=lambda *args, **kwargs: os._exit(99)):
                        self.request(self.context({"runs": [ci_run, lint_run]}),
                                     workflows=workflows)
            except Exception:
                os._exit(98)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), 91)
        # Adapter never reached: ci exists, lint absent, no outcomes.
        self.assertTrue(store._path(ci_id, "dispatch").exists())
        self.assertFalse(store._path(lint_id, "dispatch").exists())
        self.assertIsNotNone(store.dispatched(ci_id))
        self.assertIsNone(store.dispatched(lint_id))
        self.assertIsNone(store.outcome(ci_id))
        self.assertIsNone(store.outcome(lint_id))
        journal_path = store._reserve_path(publication)
        self.assertTrue(journal_path.exists())
        journal = read_json(journal_path)
        self.assertEqual(journal["batch"], batch)
        self.assertEqual({m["request_id"] for m in journal["markers"]}, {ci_id, lint_id})
        # The second index entry dangles without its marker yet.
        entries, invalid = store._seek_read(publication)
        self.assertFalse(invalid)
        self.assertEqual({identity for identity, _ in entries}, {ci_id, lint_id})
        # Exact replay recovers the same set and dispatches once.
        result = self.request(self.context({"runs": [ci_run, lint_run]}),
                              workflows=workflows)
        self.assertFalse(result["replayed"])
        self.assertEqual({run["workflow"]: run for run in result["runs"]},
                         {"ci": ci_run, "lint": lint_run})
        self.assertTrue(store._path(lint_id, "dispatch").exists())
        self.assertFalse(journal_path.exists())
        for workflow, run in (("ci", ci_run), ("lint", lint_run)):
            identity = request_id(publication, SHA, [workflow])
            self.assertEqual(store.outcome(identity)["runs"], [run])
        # A further exact replay only observes; it never dispatches again.
        with patch("mizu.vcs.invoke") as invoke:
            replay = self.request(self.context({"runs": [ci_run, lint_run]}),
                                  workflows=workflows)
        invoke.assert_not_called()
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["runs"], result["runs"])

    def test_crash_after_all_markers_before_commit_recovers_on_exact_replay(self):
        # A process can die after the final per-workflow marker but before the
        # journal commit. The uncommitted journal still proves no adapter call
        # began, so exact replay must dispatch rather than merely reconcile.
        if not hasattr(os, "fork"):
            self.skipTest("requires fork for os._exit crash simulation")
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]
        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/1"}
        lint_run = {"workflow": "lint", "run_id": "run-lint",
                    "head_sha": SHA, "url": "https://ci.invalid/2"}
        batch = request_id(publication, SHA, sorted(workflows), 1)

        pid = os.fork()
        if pid == 0:
            try:
                with patch.object(CiRequests, "_reserve_commit_locked",
                                  side_effect=lambda *args, **kwargs: os._exit(91)):
                    with patch("mizu.vcs.run",
                               side_effect=lambda *args, **kwargs: os._exit(99)):
                        self.request(self.context({"runs": [ci_run, lint_run]}),
                                     workflows=workflows)
            except Exception:
                os._exit(98)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), 91)
        journal_path = store._reserve_path(publication)
        self.assertEqual(read_json(journal_path)["batch"], batch)
        identities = [request_id(publication, SHA, [workflow], 1)
                      for workflow in workflows]
        self.assertTrue(all(store._path(identity, "dispatch").exists()
                            for identity in identities))
        self.assertTrue(all(store.outcome(identity) is None for identity in identities))

        ctx = self.context({"runs": [ci_run, lint_run]})
        with patch.object(vcs, "request_runs_via", wraps=vcs.request_runs_via) as dispatch, \
                patch.object(vcs, "reconcile_runs_via", wraps=vcs.reconcile_runs_via) as reconcile:
            result = self.request(ctx, workflows=workflows)
        self.assertEqual(dispatch.call_count, 1)
        reconcile.assert_not_called()
        self.assertFalse(result["replayed"])
        self.assertEqual({run["workflow"]: run for run in result["runs"]},
                         {"ci": ci_run, "lint": lint_run})
        self.assertFalse(journal_path.exists())

    def test_crash_after_commit_only_reconciles_never_redispatches(self):
        # Crash after the pending intent is removed but before the adapter
        # returns leaves complete markers and no outcomes. The
        # next exact replay must only reconcile and never dispatch again.
        if not hasattr(os, "fork"):
            self.skipTest("requires fork for os._exit crash simulation")
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]
        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/1"}
        lint_run = {"workflow": "lint", "run_id": "run-lint",
                    "head_sha": SHA, "url": "https://ci.invalid/2"}
        ci_id = request_id(publication, SHA, ["ci"], 1)
        lint_id = request_id(publication, SHA, ["lint"], 1)

        pid = os.fork()
        if pid == 0:
            try:
                with patch("mizu.vcs.run",
                           side_effect=lambda *args, **kwargs: os._exit(91)):
                    self.request(self.context({"runs": [ci_run, lint_run]}),
                                 workflows=workflows)
            except Exception:
                os._exit(98)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        self.assertEqual(os.waitstatus_to_exitcode(status), 91)
        # Reservation crossed its point of no return, but the adapter never answered.
        self.assertTrue(store._path(ci_id, "dispatch").exists())
        self.assertTrue(store._path(lint_id, "dispatch").exists())
        self.assertIsNone(store.outcome(ci_id))
        self.assertIsNone(store.outcome(lint_id))
        self.assertFalse(store._reserve_path(publication).exists())
        entries, invalid = store._seek_read(publication)
        self.assertFalse(invalid)
        self.assertEqual({identity for identity, _ in entries}, {ci_id, lint_id})
        # Exact replay must reconcile without a new dispatch.
        ctx = self.context({"runs": [ci_run, lint_run]})
        with patch("mizu.runtime._vcs.request_runs_via") as dispatch:
            dispatch.side_effect = AssertionError("must not redispatch after commit")
            result = self.request(ctx, workflows=workflows)
        self.assertTrue(result["replayed"])
        self.assertEqual({run["workflow"]: run for run in result["runs"]},
                         {"ci": ci_run, "lint": lint_run})
        # A further replay observes the stored outcomes with no adapter call.
        with patch("mizu.vcs.invoke") as invoke:
            replay = self.request(self.context({"runs": [ci_run, lint_run]}),
                                  workflows=workflows)
        invoke.assert_not_called()
        self.assertTrue(replay["replayed"])

    def test_malformed_reservation_journal_never_authorizes_spend(self):
        # A corrupt or ambiguous uncommitted journal must fail closed: no
        # completion and no dispatch. The adapter never runs.
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]
        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/1"}
        lint_run = {"workflow": "lint", "run_id": "run-lint",
                    "head_sha": SHA, "url": "https://ci.invalid/2"}
        batch = request_id(publication, SHA, sorted(workflows), 1)
        ci_id = request_id(publication, SHA, ["ci"], 1)
        lint_id = request_id(publication, SHA, ["lint"], 1)
        marker_ci = {"request_id": ci_id, "publication_id": publication, "sha": SHA,
                     "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00",
                     "attempt": 1, "covered": [], "batch_id": batch}
        marker_lint = {"request_id": lint_id, "publication_id": publication, "sha": SHA,
                       "workflows": ["lint"], "dispatched_at": "2026-10-20T00:00:00+00:00",
                       "attempt": 1, "covered": [], "batch_id": batch}
        def stop_before_commit(_markers):
            raise OSError("injected failure before provider point of no return")

        with self.assertRaises(OSError):
            store.mark_workflows([marker_ci, marker_lint], before_commit=stop_before_commit)
        journal_path = store._reserve_path(publication)
        # Simulate a pre-adapter crash: lose one marker but keep the complete intent.
        store._path(lint_id, "dispatch").unlink()
        good = journal_path.read_bytes()
        template = [marker_ci, marker_lint]
        # Corrupt encodings never authorize completion or dispatch.
        for raw in (b"{", b'{"version": 2, "batch": "x"}'):
            journal_path.write_bytes(raw)
            journal_check, invalid = store._reserve_read(publication)
            self.assertTrue(invalid)
            with self.assertRaises(Denied):
                store.recover_uncommitted(batch, template)
            with patch("mizu.vcs.run") as adapter:
                with self.assertRaises(Denied):
                    self.request(self.context({"runs": [ci_run, lint_run]}),
                                 workflows=workflows)
            adapter.assert_not_called()
        # An ambiguous journal (wrong batch binding, mismatched set) also refuses.
        journal_path.write_bytes(good)
        journal = read_json(journal_path)
        bad_markers = [dict(marker_lint, request_id=ci_id)]
        journal_path.write_bytes(canonical({**journal, "markers": bad_markers}))
        with patch("mizu.vcs.run") as adapter:
            with self.assertRaises(Denied):
                store.recover_uncommitted(batch, template)
            with self.assertRaises(Denied):
                self.request(self.context({"runs": [ci_run, lint_run]}),
                             workflows=workflows)
        adapter.assert_not_called()
        # A mismatched template (different covered set) refuses as well.
        journal_path.write_bytes(good)
        other = [dict(marker_ci, covered=[{"id": "wi_x", "rev": 1}]),
                 dict(marker_lint, covered=[{"id": "wi_x", "rev": 1}])]
        with self.assertRaises(Denied):
            store.recover_uncommitted(batch, other)
        # Restored evidence still recovers.
        recovered = store.recover_uncommitted(batch, template)
        self.assertEqual({m["request_id"] for m in recovered}, {ci_id, lint_id})
        self.assertFalse(journal_path.exists())

    def test_dangling_index_entry_is_repaired_by_recovery(self):
        # A seek entry without its marker (crash between index and file)
        # becomes valid when the uncommitted journal completes it.
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]
        batch = request_id(publication, SHA, sorted(workflows), 1)
        ci_id = request_id(publication, SHA, ["ci"], 1)
        lint_id = request_id(publication, SHA, ["lint"], 1)
        marker_ci = {"request_id": ci_id, "publication_id": publication, "sha": SHA,
                     "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00",
                     "attempt": 1, "covered": [], "batch_id": batch}
        marker_lint = {"request_id": lint_id, "publication_id": publication, "sha": SHA,
                       "workflows": ["lint"], "dispatched_at": "2026-10-20T00:00:00+00:00",
                       "attempt": 1, "covered": [], "batch_id": batch}
        def stop_before_commit(_markers):
            raise OSError("injected failure before provider point of no return")

        with self.assertRaises(OSError):
            store.mark_workflows([marker_ci, marker_lint], before_commit=stop_before_commit)
        journal_path = store._reserve_path(publication)
        # Simulate a crash that lost the second marker but kept its index entry.
        store._path(lint_id, "dispatch").unlink()
        entries, invalid = store._seek_read(publication)
        self.assertFalse(invalid)
        self.assertEqual(len(entries), 2)
        # Recovery completes the missing file and recommits.
        recovered = store.recover_uncommitted(batch, [marker_ci, marker_lint])
        self.assertEqual({m["request_id"] for m in recovered}, {ci_id, lint_id})
        self.assertTrue(store._path(lint_id, "dispatch").exists())
        self.assertFalse(journal_path.exists())
        rows, stopped = store._rows(strict=True)
        self.assertFalse(stopped)

    def test_damaged_workflow_evidence_authorizes_neither_retry_nor_redispatch(self):
        publication = self.receipt["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        payload = {"outcome": "not_dispatched", "request_id": identity, "attempt": 1,
                   "reason_code": "provider_rejected"}
        self.request(self.context(payload))
        store = CiRequests(self.project.root)
        record = store._path(identity, "request")
        record.write_text(json.dumps({**read_json(record), "sha": OTHER_SHA}))
        with patch("mizu.vcs.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context({}), attempt=2)
        invoke.assert_not_called()
        self.assertIsNone(store.dispatched(request_id(publication, SHA, ["ci"], 2)))
        # The seek entry still witnesses a dispatch even if both files vanish.
        record.unlink()
        store._path(identity, "dispatch").unlink()
        with patch("mizu.vcs.run") as adapter:
            with self.assertRaisesRegex(Denied, "indexed CI dispatch marker"):
                self.request(self.context({}), workflows=("ci", "lint"))
        adapter.assert_not_called()

    def test_the_capability_is_off_by_default(self):
        self.assertNotIn("vcs_request", self.config.roles["worker"].capabilities)
        self.assertNotIn("mizu_vcs_request",
                         [tool["name"] for tool in tool_definitions(self.config.roles["worker"].capabilities)])
        granted = dataclasses.replace(
            self.config.roles["worker"],
            capabilities=tuple(list(self.config.roles["worker"].capabilities) + ["vcs_request"]))
        self.assertIn("mizu_vcs_request",
                      [tool["name"] for tool in tool_definitions(granted.capabilities)])

    def covered_item(self, key="covered", checks=("unit", "lint")):
        seed = self.project.work_items.create(actor="worker", idempotency_key=key,
                                              title="Covered item")["record"]["work_item"]
        return {"id": seed["id"], "rev": seed["rev"], "checks": list(checks)}

    def request_covered(self, ctx, covered):
        return ctx.handle("vcs_request", {"publication_id": self.receipt["publication_id"],
                                          "workflows": ["ci"], "covered": covered})

    def test_a_covered_item_waits_for_the_requested_checks(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        out = self.request_covered(ctx, [covered])
        self.assertEqual(out["covered"][0]["id"], covered["id"])
        self.assertEqual(out["covered"][0]["checks"], ["lint", "unit"])
        item = self.project.work_items.get(covered["id"])
        self.assertEqual(item["status"], "blocked")
        self.assertEqual(item["wait"]["kind"], "ci")
        self.assertEqual(item["wait"]["publication_id"], self.receipt["publication_id"])
        self.assertEqual(item["wait"]["checks"], ["lint", "unit"])
        self.assertEqual(item["wait"]["sha"], SHA)
        # The holder keeps the completion decision.
        self.assertEqual(item["holder"], "worker")

    def test_an_unknown_covered_item_is_refused_before_a_run_is_spent(self):
        ctx = self.context(runs(), poll_enabled=True)
        with self.assertRaises(Denied):
            self.request_covered(ctx, [{"id": "wi_" + "0" * 32, "rev": 1, "checks": ["unit"]}])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.assertIsNone(CiRequests(self.project.root).dispatched(identity))
        self.assertIsNone(CiRequests(self.project.root).outcome(identity))

    def test_a_stale_covered_revision_is_refused_before_a_run_is_spent(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        covered["rev"] = covered["rev"] + 1
        with self.assertRaises(Denied):
            self.request_covered(ctx, [covered])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.assertIsNone(CiRequests(self.project.root).dispatched(identity))

    def test_covering_work_items_requires_the_work_item_capability(self):
        ctx = self.context(runs(), poll_enabled=True, drop=("work_items_transition",))
        covered = self.covered_item()
        with self.assertRaises(Denied):
            self.request_covered(ctx, [covered])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.assertIsNone(CiRequests(self.project.root).dispatched(identity))

    def test_covering_work_items_requires_automatic_ci_polling(self):
        ctx = self.context(runs())
        covered = self.covered_item()
        with self.assertRaises(Denied):
            self.request_covered(ctx, [covered])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.assertIsNone(CiRequests(self.project.root).dispatched(identity))

    def test_a_replay_completes_the_coverage_without_a_second_run(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        self.request_covered(ctx, [covered])
        ctx = self.context(runs(), poll_enabled=True)
        again = self.request_covered(ctx, [covered])
        self.assertTrue(again["replayed"])
        item = self.project.work_items.get(covered["id"])
        self.assertEqual(item["status"], "blocked")
        # One registration only: the replay does not wait a second time.
        self.assertEqual(item["rev"], 2)

    def test_a_replay_that_covers_other_items_reports_them_as_not_applied(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        first = self.request_covered(ctx, [covered])
        other = self.covered_item("other")
        ctx = self.context(runs(), poll_enabled=True)
        again = self.request_covered(ctx, [other])
        # The recorded run is returned; the requested coverage is reported,
        # never silently applied to a run the record does not name.
        self.assertTrue(again["replayed"])
        self.assertEqual(again["runs"], first["runs"])
        self.assertEqual(again["coverage"]["not_applied"], [other["id"]])
        self.assertEqual(self.project.work_items.get(other["id"])["status"], "open")

    def test_a_covered_item_that_cannot_take_the_wait_is_refused_before_a_run_is_spent(self):
        dropped = self.covered_item("dropped")
        self.project.work_items.transition(dropped["id"], expected_rev=dropped["rev"],
                                           status="dropped", actor="worker", reason="not needed")
        blocked = self.covered_item("blocked")
        self.project.work_items.transition(blocked["id"], expected_rev=blocked["rev"],
                                           status="blocked", actor="worker",
                                           wait={"kind": "code_change"})
        ctx = self.context(runs(), poll_enabled=True)
        for entry in (dropped, blocked):
            with self.assertRaises(Denied):
                self.request_covered(ctx, [entry])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.assertIsNone(CiRequests(self.project.root).dispatched(identity))
        self.assertIsNone(CiRequests(self.project.root).outcome(identity))

    def test_a_replay_returns_the_recorded_outcome_after_the_holder_resumes_the_item(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        first = self.request_covered(ctx, [covered])
        item = self.project.work_items.get(covered["id"])
        # The holder takes the item back: its decision outranks the coverage.
        self.project.work_items.transition(covered["id"], expected_rev=item["rev"],
                                           status="doing", actor="worker")
        ctx = self.context(runs(), poll_enabled=True)
        again = self.request_covered(ctx, [covered])
        self.assertTrue(again["replayed"])
        self.assertEqual(again["runs"], first["runs"])
        self.assertEqual(again["coverage"]["moved"], [covered["id"]])
        self.assertEqual(self.project.work_items.get(covered["id"])["status"], "doing")

    def test_a_replay_reports_only_the_items_the_recorded_request_does_not_cover(self):
        ctx = self.context(runs(), poll_enabled=True)
        first = self.covered_item("first")
        second = self.covered_item("second")
        self.request_covered(ctx, [first])
        ctx = self.context(runs(), poll_enabled=True)
        again = self.request_covered(ctx, [first, second])
        # The recorded request covers the first item, so only the second one is
        # not applied, and an item that is waiting is never reported as such.
        self.assertEqual(again["coverage"]["not_applied"], [second["id"]])
        self.assertEqual(again["coverage"]["waiting"], [first["id"]])

    def test_a_reordered_replay_is_the_same_coverage(self):
        ctx = self.context(runs(), poll_enabled=True)
        first = self.covered_item("first")
        second = self.covered_item("second")
        self.request_covered(ctx, [first, second])
        ctx = self.context(runs(), poll_enabled=True)
        again = self.request_covered(ctx, [second, first])
        self.assertEqual(again["coverage"]["not_applied"], [])
        self.assertEqual(sorted(again["coverage"]["waiting"]),
                         sorted([first["id"], second["id"]]))

    def test_the_run_record_names_the_requests_it_made(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        out = self.request_covered(ctx, [covered])
        summary = ctx.ci_request_summary()
        self.assertEqual(summary["total"], 1)
        entry = summary["requests"][0]
        self.assertEqual(entry["request_id"], out["request_id"])
        # The day is the day the request was made: the dispatch.
        marker = CiRequests(self.project.root).dispatched(out["request_id"])
        self.assertEqual(entry["date"], marker["dispatched_at"][:10])
        self.assertEqual(entry["workflows"], ["ci"])
        self.assertEqual(entry["covered"], [covered["id"]])
        # A replay of the recorded request made no new run, so the run's
        # record does not count it twice.
        self.request_covered(ctx, [covered])
        self.assertEqual(ctx.ci_request_summary()["total"], 1)

    def test_non_strict_rows_retains_only_a_stable_bounded_name_prefix(self):
        maximum = 2
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=maximum, record_limit=10)
        store = CiRequests(self.project.root, policy)
        source_names = (ci_requests.SEEK_DIR,
                        *(f"z-{number:04d}" for number in range(100)))
        observed = []

        class TrackedName(str):
            live = 0
            peak = 0

            def __new__(cls, value):
                item = super().__new__(cls, value)
                cls.live += 1
                cls.peak = max(cls.peak, cls.live)
                return item

            def __del__(self):
                type(self).live -= 1

        class Entry:
            live = 0
            peak = 0
            created = 0

            def __init__(self, name):
                self._name = name
                type(self).live += 1
                type(self).created += 1
                type(self).peak = max(type(self).peak, type(self).live)

            @property
            def name(self):
                return TrackedName(self._name)

            def is_symlink(self):
                return False

            def is_dir(self, *, follow_symlinks=True):
                return self._name == ci_requests.SEEK_DIR

            def __del__(self):
                type(self).live -= 1

        class Scandir:
            def __enter__(self):
                return (Entry(name) for name in reversed(source_names))

            def __exit__(self, *args):
                return False

        class Pattern:
            @staticmethod
            def fullmatch(name):
                observed.append(name)
                return None

        with patch.object(ci_requests.os, "scandir", return_value=Scandir()), \
                patch.object(ci_requests.os, "listdir",
                             side_effect=AssertionError("eager directory listing")), \
                patch.object(ci_requests, "ATTEMPT_FILE", Pattern):
            rows, scan_stopped = store._rows()

        self.assertEqual(rows, [])
        self.assertTrue(scan_stopped)
        self.assertEqual([str(name) for name in observed], ["z-0000", "z-0001"])
        self.assertEqual(Entry.created, len(source_names))
        self.assertLessEqual(Entry.peak, maximum + 3)
        self.assertLessEqual(TrackedName.peak, maximum + 3)

    def test_daily_and_cost_pages_accept_one_and_reject_zero(self):
        store = CiRequests(self.project.root)
        publication_id = self.receipt["publication_id"]
        identities = []
        for sha, instant in ((SHA, "2026-10-20T23:59:00+00:00"),
                             (OTHER_SHA, "2026-10-21T00:01:00+00:00")):
            identity = request_id(publication_id, sha, ["ci"])
            identities.append(identity)
            store.mark_dispatch(identity, {
                "request_id": identity, "publication_id": publication_id,
                "sha": sha, "workflows": ["ci"], "dispatched_at": instant,
            })

        daily = store.daily(limit=1)
        self.assertEqual(daily["total"], 2)
        self.assertTrue(daily["truncated"])
        self.assertEqual(daily["days"][0]["requests"], 1)
        self.assertEqual(daily["days"][0]["items"][0]["request_id"], identities[0])
        page = store.page(limit=1, offset=0)
        self.assertEqual(page["items"][0]["request_id"], identities[0])
        self.assertEqual(page["next_offset"], 1)
        for read in (lambda: store.daily(limit=0), lambda: store.page(limit=0)):
            with self.subTest(read=read), self.assertRaises(Denied):
                read()

    def test_seek_index_is_created_updated_and_read_without_a_shared_scan(self):
        store = CiRequests(self.project.root, self.config.ci_requests)
        publication = self.receipt["publication_id"]
        first = request_id(publication, SHA, ["ci"])
        second = request_id(publication, SHA, ["ci"], 2)
        for identity, day, attempt in ((first, "2026-10-20", 1), (second, "2026-10-21", 2)):
            store.mark_dispatch(identity, {
                "request_id": identity, "publication_id": publication, "sha": SHA,
                "workflows": ["ci"], "dispatched_at": f"{day}T00:00:00+00:00",
                "attempt": attempt, "possibly_duplicate_spend": attempt == 2})
        index = read_json(store._seek_path(publication))
        self.assertEqual(index["publication_id"], publication)
        self.assertEqual(index["entries"], [
            {"request_id": first, "date": "2026-10-20"},
            {"request_id": second, "date": "2026-10-21"}])
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            self.assertEqual(store.matching([publication], not_before=dt.date(2026, 10, 20)),
                             {"items": [second, first], "incomplete": False})

    def test_seek_matching_at_default_cap_with_older_unrelated_markers(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.assertEqual(store.policy.record_limit, 1000)
        mkdir(store.root)
        other = "f" * 64
        for number in range(1001):
            sha = f"{number:040x}"
            identity = request_id(other, sha, ["ci"])
            write_json(store.root / f"{identity}.dispatch.json", {
                "request_id": identity, "publication_id": other, "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2020-01-01T00:00:00+00:00"})
        publication = self.receipt["publication_id"]
        fresh = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(fresh, {
            "request_id": fresh, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        # The shared scan really is capped in this fixture, but the seek path
        # never touches it and so never reports an incomplete page.
        self.assertTrue(store._rows()[1])
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([publication], dt.date(2026, 10, 1))})
        self.assertEqual(pages, {"head": {"items": [fresh], "incomplete": False}})

    def make_legacy_publication(self, publication_id):
        """Model a receipt written before creation-time certification existed."""
        path = CiRequests(self.project.root)._seek_path(publication_id)
        self.assertTrue(path.exists())
        path.unlink()
        # Leave no empty ledger behind either: a legacy publication predates
        # both the index directory and its creation-time certification.
        with contextlib.suppress(OSError):
            path.parent.rmdir()
        with contextlib.suppress(OSError):
            path.parent.parent.rmdir()

    def write_activity(self):
        path = self.project.root / ACTIVITY
        mkdir(path.parent)
        write_json(path, uuid.uuid4().hex)
        return path

    def fresh_receipt(self, recorded_at="2036-10-22T12:00:00+00:00"):
        with patch("mizu.publication.now", return_value=recorded_at):
            return Publication.record_external(
                self.project.root, branch="main", published_sha=SHA,
                code_digest="1" * 64, approval="approval", source_commit="d" * 40,
                projection=public_source_identity({}))

    def unrelated_marker(self, store, sha, publication="f" * 64):
        identity = request_id(publication, sha, ["ci"])
        mkdir(store.root)
        write_json(store.root / f"{identity}.dispatch.json", {
            "request_id": identity, "publication_id": publication, "sha": sha,
            "workflows": ["ci"], "dispatched_at": "2026-01-01T00:00:00+00:00"})
        return identity

    def test_fresh_publication_without_index_needs_no_shared_scan(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        receipt = self.fresh_receipt()
        publication = receipt["publication_id"]
        self.make_legacy_publication(publication)
        for number in range(3):
            self.unrelated_marker(store, f"{number:040x}")
        # A controlled over-cap name list proves the shared reader would be
        # stopped and capped here without fabricating 1000 real markers.
        names = [f"{request_id('f' * 64, f'{number:040x}', ['ci'])}.dispatch.json"
                 for number in range(1001)]

        class Entry:
            def __init__(self, name):
                self.name = name

            @staticmethod
            def is_symlink():
                return False

            @staticmethod
            def is_dir(*, follow_symlinks=True):
                return False

        class Scandir:
            def __enter__(self):
                return (Entry(name) for name in names)

            @staticmethod
            def __exit__(*args):
                return False

        with patch("mizu.ci_requests.os.scandir", return_value=Scandir()):
            self.assertTrue(store._rows()[1])
        instant = dt.datetime.fromisoformat(receipt["recorded_at"])
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")) as scan, \
                patch.object(store, "_read", side_effect=AssertionError("dispatch read used")) as read:
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [], "incomplete": False}})
        scan.assert_not_called()
        read.assert_not_called()
        # Date-based callers use midnight UTC; a non-UTC instant converts to it.
        for window in (instant.date(), instant.astimezone(dt.timezone(dt.timedelta(hours=9)))):
            with self.subTest(window=window), \
                    patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
                self.assertEqual(store.matching([publication], not_before=window),
                                 {"items": [], "incomplete": False})

    def test_first_dispatch_is_found_from_its_index_without_a_scan(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        receipt = self.fresh_receipt()
        publication = receipt["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(identity, {
            "request_id": identity, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": receipt["recorded_at"]})
        self.assertTrue(store._seek_path(publication).exists())
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({
                "head": ([publication], dt.datetime.fromisoformat(receipt["recorded_at"]))})
        self.assertEqual(pages, {"head": {"items": [identity], "incomplete": False}})

    def test_unrelated_dispatch_does_not_revoke_known_empty(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        mkdir(store.root)
        publication = self.fresh_receipt()["publication_id"]
        self.make_legacy_publication(publication)
        instant = dt.datetime(2026, 6, 1, tzinfo=dt.timezone.utc)
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [], "incomplete": False}})
        self.assertTrue(store._seek_path(publication).exists())
        self.assertEqual(store._seek_read(publication), ([], False))
        # A valid dispatch for a different publication cannot revoke this
        # publication's local proof, even though it rotates the global token.
        other = "e" * 64
        identity = request_id(other, SHA, ["ci"])
        store.mark_dispatch(identity, {
            "request_id": identity, "publication_id": other, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-06-02T00:00:00+00:00"})
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [], "incomplete": False}})

    def test_established_empty_index_grows_on_first_dispatch(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        mkdir(store.root)
        publication = self.fresh_receipt()["publication_id"]
        self.make_legacy_publication(publication)
        instant = dt.datetime(2026, 6, 1, tzinfo=dt.timezone.utc)
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [], "incomplete": False}})
        self.assertEqual(store._seek_read(publication), ([], False))
        identity = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(identity, {
            "request_id": identity, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-06-02T00:00:00+00:00"})
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [identity], "incomplete": False}})
        self.assertEqual(store._seek_read(publication), ([(identity, "2026-06-02")], False))

    def test_first_lookup_after_unrelated_dispatch_is_publication_local(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        receipt = self.fresh_receipt()
        publication = receipt["publication_id"]
        self.make_legacy_publication(publication)
        instant = dt.datetime.fromisoformat(receipt["recorded_at"])
        other = "f" * 64
        other_identity = request_id(other, SHA, ["ci"])
        store.mark_dispatch(other_identity, {
            "request_id": other_identity, "publication_id": other, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2036-10-23T00:00:00+00:00"})
        self.assertFalse(store._seek_path(publication).exists())
        # An unrelated write cannot deny this publication its local proof.
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")) as scan, \
                patch.object(store, "_read", side_effect=AssertionError("dispatch read used")) as read:
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [], "incomplete": False}})
        scan.assert_not_called()
        read.assert_not_called()
        self.assertEqual(store._seek_read(publication), ([], False))

    def test_first_lookup_indexes_a_positive_legacy_binding(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        publication = "f" * 64
        identity = self.unrelated_marker(store, SHA, publication)
        instant = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        self.assertFalse(store._seek_certifiable(publication))
        with patch.object(store, "_rows",
                          side_effect=AssertionError("shared marker scan used")):
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [identity], "incomplete": False}})
        self.assertEqual(store._seek_read(publication), ([(identity, "2026-01-01")], False))

    def test_stale_unlocked_seek_miss_cannot_hide_an_existing_index(self):
        """A first miss before the lock must not serve a real entry as empty."""
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        publication = "f" * 64
        identity = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(identity, {
            "request_id": identity, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-06-02T00:00:00+00:00"})
        real_seek_read = store._seek_read
        calls = 0

        def seek_read(publication_id):
            nonlocal calls
            calls += 1
            if calls == 1:
                return None, False  # Stale observation taken before the lock.
            return real_seek_read(publication_id)

        window = dt.date(2026, 1, 1)
        with patch.object(store, "_seek_read", side_effect=seek_read), \
                patch.object(store, "_rows",
                             side_effect=AssertionError("shared scan used")) as scan:
            pages = store.matching_many({"head": ([publication], window)})
        scan.assert_not_called()
        self.assertEqual(pages, {"head": {"items": [identity], "incomplete": False}})

    def test_established_empty_index_grows_after_unrelated_dispatch(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        mkdir(store.root)  # An empty ledger can be certified locally.
        receipt = self.fresh_receipt()
        publication = receipt["publication_id"]
        self.make_legacy_publication(publication)
        instant = dt.datetime.fromisoformat(receipt["recorded_at"])
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [], "incomplete": False}})
        self.assertEqual(store._seek_read(publication), ([], False))
        # An unrelated dispatch cannot revoke the established empty index.
        other = "f" * 64
        other_identity = request_id(other, SHA, ["ci"])
        store.mark_dispatch(other_identity, {
            "request_id": other_identity, "publication_id": other, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2036-10-23T00:00:00+00:00"})
        identity = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(identity, {
            "request_id": identity, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2036-10-23T00:00:00+00:00"})
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([publication], instant)})
        self.assertEqual(pages, {"head": {"items": [identity], "incomplete": False}})
        self.assertEqual(store._seek_read(publication), ([(identity, "2036-10-23")], False))

    def test_matching_many_batches_legacy_marker_scans(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        mkdir(store.root)
        publications = [f"{number:064x}" for number in range(1, 9)]
        identities = {}
        for publication in publications:
            identity = request_id(publication, SHA, ["ci"])
            identities[publication] = identity
            write_json(store.root / f"{identity}.dispatch.json", {
                "request_id": identity, "publication_id": publication, "sha": SHA,
                "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})

        reads = []
        real_safe_read = ci_requests.safe_read

        def count_dispatch_reads(root, name, *args, **kwargs):
            if name.endswith(".dispatch.json"):
                reads.append(name)
            return real_safe_read(root, name, *args, **kwargs)

        with patch.object(ci_requests, "safe_read", side_effect=count_dispatch_reads), \
                patch.object(store, "_seek_certifiable", \
                             side_effect=AssertionError("per-publication scan used")), \
                patch.object(store, "_seek_index_entries_many", \
                             wraps=store._seek_index_entries_many) as certify, \
                patch.object(store, "_rows", \
                             side_effect=AssertionError("shared marker scan used")):
            pages = store.matching_many({"all": (publications, dt.date(2026, 10, 1))})

        self.assertEqual(pages, {"all": {"items": sorted(identities.values(), reverse=True),
                                           "incomplete": False}})
        certify.assert_called_once()
        # One complete marker pass builds the indexes; subsequent per-request
        # reads revalidate only the indexed markers, not the shared ledger.
        markers = [f"{identity}.dispatch.json" for identity in identities.values()]
        self.assertCountEqual(reads, markers * 2)
        for publication in publications:
            self.assertEqual(store._seek_read(publication),
                             ([(identities[publication], "2026-10-20")], False))

        # Later calls reuse publication-local positive indexes; they do not
        # replay the full ledger, only revalidating each exact marker.
        reads.clear()
        with patch.object(ci_requests, "safe_read", side_effect=count_dispatch_reads), \
                patch.object(store, "_rows",
                             side_effect=AssertionError("shared marker scan repeated")), \
                patch.object(store, "_seek_index_entries_many",
                             side_effect=AssertionError("index certification repeated")):
            repeated = store.matching_many({"all": (publications, dt.date(2026, 10, 1))})
        self.assertEqual(repeated, pages)
        self.assertCountEqual(reads, markers)

    def test_matching_many_keeps_empty_proofs_beside_referenced_legacy_rows(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        mkdir(store.root)
        present, empty = "a" * 64, "b" * 64
        identity = request_id(present, SHA, ["ci"])
        write_json(store.root / f"{identity}.dispatch.json", {
            "request_id": identity, "publication_id": present, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        window = dt.date(2026, 10, 1)

        with patch.object(store, "_rows",
                          side_effect=AssertionError("shared marker scan used")):
            pages = store.matching_many({
                "present": ([present], window), "empty": ([empty], window),
                "both": ([present, empty], window)})

        self.assertEqual(pages, {
            "present": {"items": [identity], "incomplete": False},
            "empty": {"items": [], "incomplete": False},
            "both": {"items": [identity], "incomplete": False}})
        self.assertEqual(store._seek_read(empty), ([], False))
        self.assertEqual(store._seek_read(present), ([(identity, "2026-10-20")], False))

    def test_batch_empty_certification_falls_back_for_unknown_ledger(self):
        for case in ("malformed", "over_budget"):
            with self.subTest(case=case):
                policy = dataclasses.replace(
                    self.config.ci_requests,
                    name_processing_limit=2 if case == "over_budget" else 100)
                store = CiRequests(self.project.root / case, policy)
                mkdir(store.root)
                publication = "f" * 64
                if case == "malformed":
                    identity = request_id("e" * 64, SHA, ["ci"])
                    (store.root / f"{identity}.dispatch.json").write_bytes(b"not JSON")
                else:
                    for number in range(3):
                        other = f"{number + 1:064x}"
                        identity = request_id(other, SHA, ["ci"])
                        write_json(store.root / f"{identity}.dispatch.json", {
                            "request_id": identity, "publication_id": other, "sha": SHA,
                            "workflows": ["ci"],
                            "dispatched_at": "2026-10-20T00:00:00+00:00"})

                with patch.object(store, "_rows", return_value=([], True)) as scan:
                    page = store.matching([publication], not_before=dt.date(2026, 10, 1))

                scan.assert_called_once()
                self.assertEqual(page, {"items": [], "incomplete": True})
                self.assertFalse(store._seek_path(publication).exists())

    def test_activity_boundary_uses_the_exact_instant_not_its_date(self):
        """A fresh-looking token cannot replace a publication-local proof."""
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        publication = self.fresh_receipt()["publication_id"]
        self.make_legacy_publication(publication)
        instant = dt.datetime.fromisoformat("2036-10-22T12:00:00+00:00")
        with patch.object(store, "establish_publications", return_value=None):
            for window in (instant, instant + dt.timedelta(microseconds=1)):
                with self.subTest(window=window), \
                        patch.object(store, "_rows", return_value=([], True)) as scan:
                    page = store.matching([publication], not_before=window)
                scan.assert_called_once()
                self.assertEqual(page, {"items": [], "incomplete": True})

    def test_backdated_activity_token_cannot_hide_in_window_dispatch(self):
        """A backdated token observation must not serve a real request as empty."""
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        publication = self.fresh_receipt()["publication_id"]
        self.make_legacy_publication(publication)
        token = self.project.root / ACTIVITY
        day_ns = 86_400 * 1_000_000_000
        # Coarse-tick/backward-jump case: mtime predates the window and ctime
        # is only as old as the observation, so both look "fresh" to a query.
        observed = token.stat().st_ctime_ns
        os.utime(token, ns=(observed - 2 * day_ns, observed - 2 * day_ns))
        ctime_ns = token.stat().st_ctime_ns
        instant = dt.datetime.fromtimestamp(ctime_ns / 1_000_000_000,
                                            dt.timezone.utc) + dt.timedelta(days=1)
        marker = request_id(publication, SHA, ["ci"])
        mkdir(store.root)
        dispatched = instant.date() + dt.timedelta(days=1)
        write_json(store.root / f"{marker}.dispatch.json", {
            "request_id": marker, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"],
            "dispatched_at": f"{dispatched.isoformat()}T00:00:00+00:00"})
        with patch.object(store, "_rows",
                          side_effect=AssertionError("shared marker scan used")):
            page = store.matching([publication], not_before=instant)
        self.assertIn(marker, page["items"])
        self.assertEqual(store._seek_read(publication),
                         ([(marker, dispatched.isoformat())], False))

    def test_uncertain_publication_proof_stays_on_the_conservative_scan(self):
        """A failed or unavailable local proof never certifies emptiness."""
        store = CiRequests(self.project.root, CiRequestEvidence())
        publication = "f" * 64
        marker = self.unrelated_marker(store, SHA, publication)
        self.write_activity()
        window = dt.date(2026, 1, 1)
        for failure in (None, Denied("proof unavailable"), OSError("unreadable")):
            with self.subTest(failure=failure):
                proof = (patch.object(store, "establish_publications",
                                      return_value=None) if failure is None else
                         patch.object(store, "establish_publications",
                                      side_effect=failure))
                with proof, patch.object(store, "_rows", wraps=store._rows) as scan:
                    page = store.matching([publication], not_before=window)
                scan.assert_called_once()
                self.assertIn(marker, page["items"])
                self.assertFalse(page["incomplete"])

    def test_activity_token_content_cannot_hide_a_marker(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        publication = "f" * 64
        marker = self.unrelated_marker(store, SHA, publication)
        window = dt.date(2026, 1, 1)
        valid = json.dumps(uuid.uuid4().hex).encode("utf-8")
        for case, content in (("valid", valid), ("not-json", b"not JSON"),
                              ("wrong-hex", b'"' + b"z" * 32 + b'"'),
                              ("integer", b"123"), ("null", b"null")):
            with self.subTest(case=case):
                self.write_activity().write_bytes(content)
                with patch.object(store, "_rows",
                                  side_effect=AssertionError("shared marker scan used")):
                    page = store.matching([publication], not_before=window)
                self.assertIn(marker, page["items"])

    def test_known_empty_page_is_not_marked_incomplete_by_an_unrelated_scan(self):
        store = CiRequests(self.project.root, CiRequestEvidence())
        self.write_activity()
        fresh = self.fresh_receipt()["publication_id"]
        legacy = "not-a-publication-id"  # No index or freshness proof is possible.
        window = dt.datetime(2036, 1, 1, tzinfo=dt.timezone.utc)
        rows = [{"date": "2036-01-02", "request_id": "legacy-request",
                 "publication_id": legacy}]
        with patch.object(store, "_rows", return_value=(rows, True)) as scan:
            pages = store.matching_many({
                "fresh": ([fresh], window), "legacy": ([legacy], window),
                "both": ([fresh, legacy], window)})
        self.assertEqual(scan.call_count, 1)
        self.assertEqual(pages["fresh"], {"items": [], "incomplete": False})
        self.assertEqual(pages["legacy"], {"items": ["legacy-request"],
                                           "incomplete": True})
        self.assertEqual(pages["both"], {"items": ["legacy-request"],
                                         "incomplete": True})

    def test_malformed_index_or_candidate_fails_closed(self):
        store = CiRequests(self.project.root, self.config.ci_requests)
        publication = self.receipt["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        marker = {"request_id": identity, "publication_id": publication, "sha": SHA,
                  "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"}
        store.mark_dispatch(identity, marker)
        path = store._seek_path(publication)
        good = read_json(path)
        query = {"head": ([publication], dt.date(2026, 10, 1))}
        path.write_text("{not-json", encoding="utf-8")
        self.assertTrue(store.matching_many(query)["head"]["incomplete"])
        write_json(path, {**good, "entries": good["entries"] * 2})
        self.assertTrue(store.matching_many(query)["head"]["incomplete"])
        # A well-formed index whose candidate no longer agrees with its marker
        # is stale; it must not be returned as a complete absence or identity.
        write_json(path, {**good, "entries": [{**good["entries"][0], "date": "2026-10-21"}]})
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            self.assertEqual(store.matching_many(query),
                             {"head": {"items": [], "incomplete": True}})
        write_json(path, good)
        store._path(identity, "dispatch").unlink()
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            self.assertEqual(store.matching_many(query),
                             {"head": {"items": [], "incomplete": True}})

    def test_malformed_index_marks_only_affected_pages_incomplete(self):
        store = CiRequests(self.project.root, self.config.ci_requests)
        first, second = self.receipt["publication_id"], "f" * 64
        for publication, sha in ((first, SHA), (second, OTHER_SHA)):
            identity = request_id(publication, sha, ["ci"])
            store.mark_dispatch(identity, {
                "request_id": identity, "publication_id": publication, "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        store._seek_path(first).write_text("{not-json", encoding="utf-8")
        window = dt.date(2026, 10, 1)
        pages = store.matching_many({"one": ([first], window), "two": ([second], window),
                                     "both": ([first, second], window)})
        self.assertTrue(pages["one"]["incomplete"])
        self.assertTrue(pages["both"]["incomplete"])
        self.assertFalse(pages["two"]["incomplete"])

    def test_many_seek_indexes_do_not_crowd_legacy_marker(self):
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=100)
        store = CiRequests(self.project.root, policy)
        target = self.receipt["publication_id"]
        self.make_legacy_publication(target)
        legacy_identity = request_id(target, OTHER_SHA, ["ci"])
        mkdir(store.root)
        write_json(store.root / f"{legacy_identity}.dispatch.json", {
            "request_id": legacy_identity, "publication_id": target,
            "sha": OTHER_SHA, "workflows": ["ci"],
            "dispatched_at": "2026-09-01T00:00:00+00:00"})
        for number in range(20):
            other = f"{number:064x}"
            if other == target:
                continue
            identity = request_id(other, SHA, ["ci"])
            store.mark_dispatch(identity, {
                "request_id": identity, "publication_id": other, "sha": SHA,
                "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        self.assertTrue((store.root / ci_requests.SEEK_DIR).is_dir())
        self.assertEqual(store._seek_path(target).parent.name, ci_requests.SEEK_DIR)
        ledger_names = sorted(path.name for path in store.root.iterdir())
        self.assertIn(ci_requests.SEEK_DIR, ledger_names)
        self.assertFalse(any(name.startswith("seek-") for name in ledger_names))
        self.assertFalse(store._seek_certifiable(target))
        fresh = request_id(target, SHA, ["ci"])
        store.mark_dispatch(fresh, {
            "request_id": fresh, "publication_id": target, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-21T00:00:00+00:00"})
        self.assertFalse(store._seek_path(target).exists())
        found = store.matching([target], not_before=dt.date(2026, 9, 1))
        self.assertIn(legacy_identity, found["items"])
        self.assertIn(fresh, found["items"])
        rows, _ = store._rows(strict=True)
        self.assertIn(legacy_identity, {row["request_id"] for row in rows})

    def test_malformed_index_does_not_force_indexed_pages_onto_capped_scan(self):
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=5)
        store = CiRequests(self.project.root, policy)
        good, bad, legacy_pub = self.receipt["publication_id"], "f" * 64, "e" * 64
        good_identity = request_id(good, SHA, ["ci"])
        store.mark_dispatch(good_identity, {
            "request_id": good_identity, "publication_id": good, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        bad_identity = request_id(bad, OTHER_SHA, ["ci"])
        store.mark_dispatch(bad_identity, {
            "request_id": bad_identity, "publication_id": bad, "sha": OTHER_SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        store._seek_path(bad).write_text("{not-json", encoding="utf-8")
        for number in range(6):
            sha = f"{number:040x}"
            identity = request_id(legacy_pub, sha, ["ci"])
            write_json(store.root / f"{identity}.dispatch.json", {
                "request_id": identity, "publication_id": legacy_pub, "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2020-01-01T00:00:00+00:00"})
        self.assertTrue(store._rows()[1])
        window = dt.date(2026, 10, 1)
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            good_only = store.matching_many({"good": ([good], window)})["good"]
        self.assertEqual(good_only, {"items": [good_identity], "incomplete": False})
        pages = store.matching_many({
            "good": ([good], window),
            "bad": ([bad], window),
            "mixed": ([good, legacy_pub], window)})
        self.assertEqual(pages["good"], {"items": [good_identity], "incomplete": False})
        self.assertTrue(pages["bad"]["incomplete"])
        self.assertIn(good_identity, pages["mixed"]["items"])
        self.assertTrue(pages["mixed"]["incomplete"])

    def test_legacy_publication_without_index_stays_on_the_conservative_scan(self):
        policy = dataclasses.replace(self.config.ci_requests, record_limit=1)
        store = CiRequests(self.project.root, policy)
        publication = self.receipt["publication_id"]
        self.make_legacy_publication(publication)
        mkdir(store.root)
        for sha in (SHA, OTHER_SHA):
            identity = request_id(publication, sha, ["ci"])
            write_json(store.root / f"{identity}.dispatch.json", {
                "request_id": identity, "publication_id": publication, "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        self.assertFalse(store._seek_path(publication).exists())
        with patch.object(store, "_rows", wraps=store._rows) as scan:
            found = store.matching([publication], not_before=dt.date(2026, 10, 1))
        self.assertEqual(scan.call_count, 1)
        self.assertEqual(set(scan.call_args.kwargs), {"dropped"})
        self.assertTrue(found["incomplete"])
        third = request_id(publication, "c" * 40, ["ci"])
        store.mark_dispatch(third, {
            "request_id": third, "publication_id": publication, "sha": "c" * 40,
            "workflows": ["ci"], "dispatched_at": "2026-10-21T00:00:00+00:00"})
        self.assertFalse(store._seek_path(publication).exists())

    def test_quiet_certification_accepts_a_never_created_ledger(self):
        store = CiRequests(self.project.root / "never-dispatched", self.config.ci_requests)
        self.assertFalse(store.root.exists())
        self.assertEqual(store.quiet_activity(), store.activity())

    def test_idle_ledger_cleans_superseded_flat_seek_for_quiet_certification(self):
        store, identity, marker = self.pending_marker()
        no_spend = {key: value for key, value in marker.items() if key != "dispatched_at"}
        no_spend.update(outcome="not_dispatched", reason_code="provider_rejected",
                        runs=[], requested_at="2026-10-21T00:00:00+00:00")
        store.record_outcome(identity, no_spend)
        for path in (store.root / "seek").glob("*.json"):
            path.unlink()
        publication = self.receipt["publication_id"]
        legacy_path = store.root / f"seek-{publication}.json"
        write_json(legacy_path, {"version": 1, "publication_id": publication,
                                 "entries": [{"request_id": identity,
                                              "date": "2026-10-20"}]})
        first = store.quiet_activity()
        self.assertIsNotNone(first)
        self.assertFalse(legacy_path.exists())
        self.assertIsNotNone(store.quiet_activity())

    def test_superseded_flat_seek_index_is_removed_before_new_seek(self):
        store = CiRequests(self.project.root, self.config.ci_requests)
        old_publication = self.receipt["publication_id"]
        old_identity = request_id(old_publication, SHA, ["ci"])
        mkdir(store.root)
        write_json(store.root / f"{old_identity}.dispatch.json", {
            "request_id": old_identity, "publication_id": old_publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        legacy_path = store.root / f"seek-{old_publication}.json"
        write_json(legacy_path, {"version": 1, "publication_id": old_publication,
                                 "entries": [{"request_id": old_identity,
                                              "date": "2026-10-20"}]})
        fresh_publication = "f" * 64
        fresh = request_id(fresh_publication, SHA, ["ci"])
        store.mark_dispatch(fresh, {
            "request_id": fresh, "publication_id": fresh_publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-21T00:00:00+00:00"})
        self.assertFalse(legacy_path.exists())
        self.assertTrue(store._seek_path(fresh_publication).exists())
        rows, stopped = store._rows(strict=True)
        self.assertFalse(stopped)
        self.assertIn(old_identity, {row["request_id"] for row in rows})
        self.assertEqual(store.matching([fresh_publication],
                                        not_before=dt.date(2026, 10, 1)),
                         {"items": [fresh], "incomplete": False})

    def test_dispatch_does_not_proceed_when_its_index_cannot_be_written(self):
        store = CiRequests(self.project.root, self.config.ci_requests)
        publication = self.receipt["publication_id"]
        first = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(first, {
            "request_id": first, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        index = read_json(store._seek_path(publication))
        second = request_id(publication, SHA, ["ci"], 2)
        marker = {"request_id": second, "publication_id": publication, "sha": SHA,
                  "workflows": ["ci"], "dispatched_at": "2026-10-21T00:00:00+00:00",
                  "attempt": 2, "possibly_duplicate_spend": True}
        original = ci_requests.write_json

        def fail_index(path, value, **kwargs):
            if path == store._seek_path(publication):
                raise OSError("index is not writable")
            return original(path, value, **kwargs)

        with patch("mizu.ci_requests.write_json", fail_index):
            with self.assertRaises(OSError):
                store.mark_dispatch(second, marker)
        self.assertIsNone(store.dispatched(second))
        self.assertEqual(read_json(store._seek_path(publication)), index)

    def test_matching_scans_newest_first_and_stops_at_the_window(self):
        store = CiRequests(self.project.root)
        publication_id = self.receipt["publication_id"]
        self.make_legacy_publication(publication_id)
        other = "f" * 64
        rows = [
            {"date": "2026-09-30", "request_id": "older-match", "publication_id": publication_id},
            {"date": "2026-10-01", "request_id": "window-match", "publication_id": publication_id},
            {"date": "2026-10-02", "request_id": "newer-match", "publication_id": publication_id},
            {"date": "2026-10-03", "request_id": "newer-other", "publication_id": other},
        ]
        with patch.object(store, "_rows", return_value=(rows, False)):
            found = store.matching([publication_id], not_before=dt.date(2026, 10, 1))
        self.assertEqual(found, {"items": ["newer-match", "window-match"],
                                 "incomplete": False})

    def test_matching_many_filters_distinct_windows_in_one_scan(self):
        store = CiRequests(self.project.root)
        publication_id = self.receipt["publication_id"]
        self.make_legacy_publication(publication_id)
        other = "f" * 64
        rows = [
            {"date": "2026-09-30", "request_id": "older-match", "publication_id": publication_id},
            {"date": "2026-10-01", "request_id": "window-match", "publication_id": publication_id},
            {"date": "2026-10-02", "request_id": "other-match", "publication_id": other},
            {"date": "2026-10-03", "request_id": "newer-other", "publication_id": other},
        ]
        queries = {"head": ([publication_id], dt.date(2026, 10, 1)),
                   "later": ([other], dt.date(2026, 10, 3))}
        with patch.object(store, "_rows", return_value=(rows, False)) as scan:
            pages = store.matching_many(queries)
        self.assertEqual(scan.call_count, 1)
        self.assertEqual(pages, {
            "head": {"items": ["window-match"], "incomplete": False},
            "later": {"items": ["newer-other"], "incomplete": False}})
        with patch.object(store, "_rows", side_effect=OSError("unreadable")):
            self.assertEqual(store.matching_many(queries), {
                key: {"items": [], "incomplete": True} for key in queries})

    def test_matching_fails_closed_on_stopped_or_unreadable_scan(self):
        store = CiRequests(self.project.root)
        publication_id = self.receipt["publication_id"]
        self.make_legacy_publication(publication_id)
        rows = [{"date": "2026-10-02", "request_id": "match",
                 "publication_id": publication_id}]
        with patch.object(store, "_rows", return_value=(rows, True)):
            self.assertEqual(store.matching([publication_id], not_before=dt.date(2026, 10, 1)),
                             {"items": ["match"], "incomplete": True})
        with patch.object(store, "_rows", side_effect=OSError("unreadable")):
            self.assertEqual(store.matching([publication_id], not_before=dt.date(2026, 10, 1)),
                             {"items": [], "incomplete": True})
        with self.assertRaises(Denied):
            store.matching([publication_id], not_before=dt.datetime(2026, 10, 1))
        # A filter value that cannot name an index is not malformed evidence.
        opaque = "not-a-publication-id"
        with patch.object(store, "_rows", return_value=(
                [{"date": "2026-10-02", "request_id": "match", "publication_id": opaque}],
                False)):
            self.assertEqual(store.matching([opaque], not_before=dt.date(2026, 10, 1)),
                             {"items": ["match"], "incomplete": False})

    def test_matching_distinguishes_missing_ledger_from_unreadable_path(self):
        store = CiRequests(self.project.root)
        publication_id = self.receipt["publication_id"]
        window = dt.date(2026, 10, 1)
        missing = CiRequests(self.project.root / "absent-project")
        self.assertEqual(missing.matching([publication_id], not_before=window),
                         {"items": [], "incomplete": False})
        mkdir(store.root.parent)
        if store.root.exists():
            shutil.rmtree(store.root)
        store.root.write_text("not a directory")
        self.assertEqual(store.matching([publication_id], not_before=window),
                         {"items": [], "incomplete": True})

    def test_matching_fails_closed_for_unreadable_dispatch_marker(self):
        store = CiRequests(self.project.root)
        publication_id = self.receipt["publication_id"]
        self.make_legacy_publication(publication_id)
        identity = request_id(publication_id, SHA, ["ci"])
        mkdir(store.root)
        store._path(identity, "dispatch").write_text("{not-valid-json")
        found = store.matching([publication_id], not_before=dt.date(2026, 10, 1))
        self.assertEqual(found, {"items": [], "incomplete": True})

    def test_persisted_covered_revisions_require_positive_integer(self):
        publication_id = self.receipt["publication_id"]
        timestamp = "2026-10-20T23:59:00+00:00"
        for revision, accepted in ((1, True), (0, False)):
            with self.subTest(revision=revision):
                identity = request_id(publication_id, SHA, ["ci"])
                covered = [{"id": "wi_" + "1" * 32, "rev": revision}]
                outcome = {
                    "request_id": identity, "publication_id": publication_id,
                    "sha": SHA, "workflows": ["ci"], "requested_at": timestamp,
                    "runs": runs()["runs"], "covered": covered,
                }
                marker = {"date": "2026-10-20", "publication_id": publication_id,
                          "sha": SHA, "workflows": ["ci"]}
                summary = _summary(outcome, identity, marker)
                self.assertEqual(summary is not None, accepted)

                dispatch = {
                    "request_id": identity, "publication_id": publication_id,
                    "sha": SHA, "workflows": ["ci"], "dispatched_at": timestamp,
                    "covered": covered,
                }
                unresolved = _unresolved_summary(dispatch, identity)
                self.assertEqual(unresolved is not None, accepted)

    def test_the_daily_listing_groups_the_recorded_requests(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        self.request_covered(ctx, [covered])
        listing = CiRequests(self.project.root).daily()
        self.assertEqual(listing["total"], 1)
        self.assertFalse(listing["truncated"])
        self.assertFalse(listing["scan_stopped"])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        marker = CiRequests(self.project.root).dispatched(identity)
        day = listing["days"][0]
        # The day is the day the request was made: the dispatch.
        self.assertEqual(day["date"], marker["dispatched_at"][:10])
        self.assertEqual(day["requests"], 1)
        self.assertEqual(day["covered_items"], 1)
        item = day["items"][0]
        self.assertEqual(item["request_id"], identity)
        self.assertEqual(item["sha"], SHA)
        self.assertEqual(item["workflows"], ["ci"])
        self.assertEqual(item["runs"][0]["run_id"], "run-1")
        self.assertEqual(item["covered"], [{"id": covered["id"], "rev": covered["rev"]}])

    def test_daily_validates_marker_outcome_identity_and_provider_runs(self):
        store = CiRequests(self.project.root)
        publication = self.receipt["publication_id"]
        workflows = ["ci", "lint"]
        identity = request_id(publication, SHA, workflows)
        marker = {"request_id": identity, "publication_id": publication, "sha": SHA,
                  "workflows": workflows, "dispatched_at": "2026-10-20T23:59:00+00:00"}
        outcome = {"request_id": identity, "publication_id": publication, "sha": SHA,
                   "workflows": list(reversed(workflows)), "requested_at": "2026-10-21T00:01:00+00:00",
                   "runs": [runs(workflow=name)["runs"][0] for name in workflows]}
        store.mark_dispatch(identity, marker)
        store.record_outcome(identity, outcome)
        # A second valid request survives every damaged neighbor.
        other_id = request_id(publication, OTHER_SHA, ["ci"])
        store.mark_dispatch(other_id, {**marker, "request_id": other_id, "sha": OTHER_SHA,
                                       "workflows": ["ci"]})
        store.record_outcome(other_id, {**outcome, "request_id": other_id, "sha": OTHER_SHA,
                                       "workflows": ["ci"], "runs": runs(OTHER_SHA)["runs"]})
        path = store.root / f"{identity}.request.json"

        def rows():
            listing = store.daily()
            return {row["request_id"]: row for day in listing["days"] for row in day["items"]}

        self.assertEqual(rows()[identity]["state"], "resolved")
        self.assertEqual(rows()[identity]["workflows"], list(reversed(workflows)))
        invalid_runs = [None, [], [1], ["run"], [{}],
                        [{**outcome["runs"][0], "run_id": ""}],
                        [{**outcome["runs"][0], "run_id": "x" * 129}],
                        [{**outcome["runs"][0], "url": "x" * 4097}],
                        [{**outcome["runs"][0], "head_sha": OTHER_SHA}],
                        [outcome["runs"][0]],
                        [outcome["runs"][0], outcome["runs"][0]],
                        [{**outcome["runs"][0], "extra": True}, outcome["runs"][1]]]
        cases = [{"runs": value} for value in invalid_runs] + [
            {"request_id": "f" * 64}, {"publication_id": "f" * 64},
            {"sha": OTHER_SHA}, {"workflows": ["ci", "other"]},
            {"workflows": ["ci", 1]}]
        for change in cases:
            with self.subTest(change=change):
                path.write_text(json.dumps({**outcome, **change}), encoding="utf-8")
                found = rows()
                self.assertEqual(set(found), {identity, other_id})
                self.assertEqual(found[identity]["state"], "unresolved")
                self.assertEqual(found[identity]["runs"], [])
                self.assertEqual(found[other_id]["state"], "resolved")

        # A correctly shaped marker whose identity does not recompute is not evidence.
        path.write_text(json.dumps(outcome), encoding="utf-8")
        marker_path = store.root / f"{identity}.dispatch.json"
        for change in ({"publication_id": "f" * 64}, {"sha": OTHER_SHA},
                       {"workflows": ["other"]}, {"request_id": "f" * 64},
                       {"workflows": []}, {"sha": "g" * 40}):
            with self.subTest(marker=change):
                marker_path.write_text(json.dumps({**marker, **change}), encoding="utf-8")
                found = rows()
                self.assertEqual(set(found), {other_id})
                self.assertEqual(found[other_id]["state"], "resolved")

    def test_the_daily_listing_names_a_dispatch_whose_outcome_names_another_request(self):
        ctx = self.context(runs(), poll_enabled=True)
        self.request_covered(ctx, [])
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        path = CiRequests(self.project.root).root / f"{identity}.request.json"
        path.write_text("{\"request_id\": \"other\"}", encoding="utf-8")
        # A readable outcome that names another request is never returned
        # unvalidated, and it is not a reason to hide the request: the
        # dispatch marker shows the adapter attempt began, so a CI run may
        # have been spent and the request is listed as unresolved.
        listing = CiRequests(self.project.root).daily()
        self.assertEqual(listing["total"], 1)
        item = listing["days"][0]["items"][0]
        self.assertEqual(item["request_id"], identity)
        self.assertEqual(item["state"], "unresolved")
        self.assertEqual(item["runs"], [])

    def test_the_daily_listing_skips_a_damaged_record_beside_a_valid_one(self):
        ctx = self.context(runs(), poll_enabled=True)
        self.request_covered(ctx, [])
        store = CiRequests(self.project.root)
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        # A malformed record and an oversized one must not deny the view: the
        # valid record beside them is still listed.
        (store.root / ("d" * 64 + ".request.json")).write_text("{not json", encoding="utf-8")
        (store.root / ("e" * 64 + ".request.json")).write_text("x" * 9000, encoding="utf-8")
        listing = store.daily()
        self.assertEqual(listing["total"], 1)
        self.assertEqual(listing["days"][0]["items"][0]["request_id"], identity)

    def test_a_request_is_dated_by_the_day_it_was_dispatched(self):
        # The provider is asked at 23:59Z on one day and answers at 00:01Z on
        # the next. The request was made on the first day, so both views
        # count it there.
        dispatch = "2026-10-20T23:59:00+00:00"
        answer = "2026-10-21T00:01:00+00:00"
        state = {"dispatched": False}
        original = CiRequests.mark_workflows

        def mark_workflows(store, markers, before_commit=None):
            state["dispatched"] = True
            return original(store, markers, before_commit=before_commit)

        def clock():
            return answer if state["dispatched"] else dispatch

        ctx = self.context(runs(), poll_enabled=True)
        with patch("mizu.context_vcs_request_tools.now", clock), \
                patch.object(CiRequests, "mark_workflows", mark_workflows):
            out = self.request(ctx)
        # The answer really did arrive on the next day.
        self.assertEqual(out["requested_at"], answer)
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        marker = CiRequests(self.project.root).dispatched(identity)
        self.assertEqual(marker["dispatched_at"], dispatch)
        # The run's own record names the day the request was made.
        summary = ctx.ci_request_summary()
        self.assertEqual(summary["total"], 1)
        self.assertEqual(summary["requests"][0]["state"], "resolved")
        self.assertEqual(summary["requests"][0]["date"], "2026-10-20")
        # The per-day listing counts it on the same day.
        listing = CiRequests(self.project.root).daily()
        self.assertEqual(listing["total"], 1)
        self.assertEqual(listing["days"][0]["date"], "2026-10-20")
        self.assertEqual(listing["days"][0]["requests"], 1)
        self.assertEqual(listing["days"][0]["items"][0]["state"], "resolved")

    def test_daily_uses_utc_dispatch_day_in_both_resolution_states(self):
        store = CiRequests(self.project.root)
        publication = self.receipt["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        marker = {"request_id": identity, "publication_id": publication,
                  "sha": SHA, "workflows": ["ci"],
                  "dispatched_at": "2026-10-21T00:30:00+09:00"}
        store.mark_dispatch(identity, marker)
        before = store.daily()
        self.assertEqual(before["days"][0]["date"], "2026-10-20")
        self.assertEqual(before["days"][0]["items"][0]["state"], "unresolved")
        store.record_outcome(identity, {
            "request_id": identity, "publication_id": publication,
            "sha": SHA, "workflows": ["ci"], "runs": runs()["runs"],
            "requested_at": "2026-10-22T00:00:00+00:00"})
        after = store.daily()
        self.assertEqual(after["days"][0]["date"], "2026-10-20")
        self.assertEqual(after["days"][0]["requests"], 1)
        self.assertEqual(after["days"][0]["items"][0]["state"], "resolved")

    def test_the_daily_listing_names_a_dispatch_whose_outcome_is_invalid(self):
        ctx = self.context(runs(), poll_enabled=True)
        self.request_covered(ctx, [])
        store = CiRequests(self.project.root)
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        path = store.root / f"{identity}.request.json"
        path.write_text("[]", encoding="utf-8")
        # The invalid outcome is never returned unvalidated.
        with self.assertRaises(Denied):
            store.outcome(identity)
        # The dispatch marker still proves an adapter attempt began and may
        # have spent a run, so it is listed as unresolved rather than hidden.
        listing = store.daily()
        self.assertEqual(listing["total"], 1)
        item = listing["days"][0]["items"][0]
        self.assertEqual(item["request_id"], identity)
        self.assertEqual(item["state"], "unresolved")
        self.assertEqual(item["runs"], [])
        # The refusal path agrees with the listing: the request is not
        # retried blindly, so no second CI run is spent.
        with self.assertRaises(Denied):
            self.request(self.context(runs(), poll_enabled=True))

    def test_the_daily_listing_names_a_dispatch_whose_outcome_is_oversized(self):
        ctx = self.context(runs(), poll_enabled=True)
        self.request_covered(ctx, [])
        store = CiRequests(self.project.root)
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        path = store.root / f"{identity}.request.json"
        path.write_text(json.dumps({"request_id": identity, "pad": "x" * (RECORD_BYTES + 1)}),
                        encoding="utf-8")
        # The oversized outcome is never returned unvalidated.
        with self.assertRaises(LimitExceeded):
            store.outcome(identity)
        # The dispatch marker still proves an adapter attempt began and may
        # have spent a run, so it is listed as unresolved rather than hidden.
        listing = store.daily()
        self.assertEqual(listing["total"], 1)
        item = listing["days"][0]["items"][0]
        self.assertEqual(item["request_id"], identity)
        self.assertEqual(item["state"], "unresolved")
        self.assertEqual(item["runs"], [])

    def test_the_daily_listing_does_not_name_a_dispatch_whose_marker_is_invalid(self):
        # A marker that cannot be validated has no instant to date the
        # request by, so the request is not listed at all.
        store = CiRequests(self.project.root)
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        store.mark_dispatch(identity, {"request_id": identity,
                                       "publication_id": "e" * 64, "sha": SHA,
                                       "workflows": ["ci"],
                                       "dispatched_at": "not-an-instant"})
        listing = store.daily()
        self.assertEqual(listing["total"], 0)
        self.assertEqual(listing["days"], [])

    def test_an_undatable_dispatch_marker_does_not_hide_valid_requests(self):
        # A timezone-aware instant at the edge of the representable range can
        # parse yet have no representable UTC date. Such a marker is invalid
        # and is skipped, without denying the valid requests beside it and
        # without aborting either listing path.
        store = CiRequests(self.project.root)
        publication = "b" * 64
        for sha, timestamp in (
                ("a" * 40, "0001-01-01T00:00:00+01:00"),
                ("c" * 40, "2026-10-20T00:00:00+00:00")):
            identity = request_id(publication, sha, ["ci"])
            store.mark_dispatch(identity, {
                "request_id": identity, "publication_id": publication,
                "sha": sha, "workflows": ["ci"], "dispatched_at": timestamp})
        undatable = request_id(publication, "a" * 40, ["ci"])
        self.assertIsNone(_unresolved_summary(store.dispatched(undatable), undatable))
        daily = store.daily()
        self.assertEqual(daily["total"], 1)
        self.assertEqual(daily["days"][0]["date"], "2026-10-20")
        self.assertEqual(store.page()["total"], 1)

    def test_the_run_record_file_names_the_requests_it_made(self):
        config = dataclasses.replace(self.config, vcs=adapter_settings(runs()))
        role = dataclasses.replace(
            config.roles["worker"],
            capabilities=tuple([*config.roles["worker"].capabilities, "vcs_request"]))
        config = dataclasses.replace(config, roles={**config.roles, "worker": role})
        def work(ctx, *_):
            ctx.handle("vcs_request", {"publication_id": self.receipt["publication_id"],
                                       "workflows": ["ci"]})
        result = Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        record = read_json(self.project.root / "runs" / result["run"] / "result.json")
        self.assertEqual(record["ci_requests"]["total"], 1)
        entry = record["ci_requests"]["requests"][0]
        self.assertEqual(entry["request_id"],
                         request_id(self.receipt["publication_id"], SHA, ["ci"]))
        self.assertEqual(entry["state"], "resolved")
        self.assertEqual(entry["workflows"], ["ci"])

    def test_the_interrupted_run_record_names_the_requests_it_made(self):
        config = dataclasses.replace(self.config, vcs=adapter_settings(runs()))
        role = dataclasses.replace(
            config.roles["worker"],
            capabilities=tuple([*config.roles["worker"].capabilities, "vcs_request"]))
        config = dataclasses.replace(config, roles={**config.roles, "worker": role})
        def work(ctx, *_):
            ctx.handle("vcs_request", {"publication_id": self.receipt["publication_id"],
                                       "workflows": ["ci"]})
            raise RuntimeError("the unit failed after spending a CI run")
        with self.assertRaises(RuntimeError):
            Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        run_dirs = self.project.root / "runs"
        interrupted = [path for path in run_dirs.iterdir()
                       if path.is_dir() and (path / "error.json").is_file()]
        self.assertEqual(len(interrupted), 1)
        record = read_json(interrupted[0] / "error.json")
        self.assertEqual(record["ci_requests"]["total"], 1)
        self.assertEqual(record["ci_requests"]["requests"][0]["state"], "resolved")

    def test_a_spent_request_stays_named_when_the_wait_registration_fails(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        with patch.object(self.project.work_items, "transition",
                          side_effect=Denied("Work item changed; re-read before transitioning")):
            with self.assertRaises(Denied):
                self.request_covered(ctx, [covered])
        # The run was spent and the outcome is durable, so the request stays
        # named even though the wait registration failed afterwards.
        self.assertIsNotNone(CiRequests(self.project.root).outcome(identity))
        summary = ctx.ci_request_summary()
        self.assertEqual(summary["total"], 1)
        entry = summary["requests"][0]
        self.assertEqual(entry["request_id"], identity)
        self.assertEqual(entry["covered"], [covered["id"]])
        self.assertEqual(entry["state"], "resolved")

    def test_an_unresolved_dispatch_is_named_in_the_run_record_and_the_day_listing(self):
        # The provider answers with a run bound to another commit, so the
        # request is refused after it was dispatched: a CI run may have been
        # spent and its result is unknown.
        ctx = self.context(runs(head_sha=OTHER_SHA))
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        with self.assertRaises(Denied):
            self.request(ctx)
        summary = ctx.ci_request_summary()
        self.assertEqual(summary["total"], 1)
        self.assertEqual(summary["requests"][0]["request_id"], identity)
        self.assertEqual(summary["requests"][0]["state"], "unresolved")
        listing = CiRequests(self.project.root).daily()
        self.assertEqual(listing["total"], 1)
        item = listing["days"][0]["items"][0]
        self.assertEqual(item["request_id"], identity)
        self.assertEqual(item["state"], "unresolved")
        self.assertEqual(item["runs"], [])

    def test_the_delegation_failure_record_names_the_requests_it_made(self):
        # A delegation that fails writes the child's own record; it names the
        # same CI request summary the completed delegation record carries.
        config = dataclasses.replace(self.config, vcs=adapter_settings(runs()))
        roles = dict(config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"],
            capabilities=tuple([*roles["worker"].capabilities, "delegate", "vcs_request"]))
        roles["helper"] = dataclasses.replace(
            roles["searcher"], name="helper", capabilities=("files", "read", "finish"))
        config = dataclasses.replace(config, roles=roles)
        def work(ctx, *_):
            if ctx.role.name == "helper":
                raise RuntimeError("the child failed")
            ctx.handle("delegate", {"role": "helper", "task": "spend a CI run"})
        result = Engine(config, driver=ScriptDriver(work)).run(self.project, "worker")
        run_dirs = self.project.root / "runs"
        children = [path for path in run_dirs.iterdir()
                    if path.is_dir() and (path / "error.json").is_file()]
        self.assertEqual(len(children), 1)
        record = read_json(children[0] / "error.json")
        # The failed child's record carries the same CI request summary the
        # completed delegation record carries. A delegation child may not hold
        # the CI request capability, so the summary is empty.
        self.assertIn("ci_requests", record)
        self.assertEqual(record["ci_requests"]["total"], 0)

    def test_the_daily_listing_op_reads_local_evidence_only(self):
        ctx = self.context(runs(), poll_enabled=True, add=("vcs_read",))
        self.request_covered(ctx, [])
        out = ctx.handle("vcs_read", {"op": "ci_requests"})
        self.assertEqual(out["total"], 1)
        self.assertEqual(out["days"][0]["requests"], 1)
        with self.assertRaises(Denied):
            ctx.handle("vcs_read", {"op": "ci_requests", "branch": "mizu"})

    def over_cap_ledger(self, store):
        """Write name-limit + 1 valid, unrelated dispatch markers."""
        other = "f" * 64
        for number in range(store.policy.name_processing_limit + 1):
            sha = f"{number:040x}"
            identity = request_id(other, sha, ["ci"])
            write_json(store.root / f"{identity}.dispatch.json", {
                "request_id": identity, "publication_id": other, "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2026-01-01T00:00:00+00:00"})
        self.assertTrue(store._rows()[1])

    def published_head(self):
        """Publish through the real prepare/dispatch/complete receipt path."""
        publication = Publication(self.project.root, "e" * 40, "2" * 64, "published",
                                  "push", projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        return publication.complete(intent, SHA)

    def test_creation_index_proves_empty_despite_over_cap_shared_ledger(self):
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=100)
        store = CiRequests(self.project.root, policy)
        self.over_cap_ledger(store)
        publication = self.published_head()["publication_id"]
        instant = dt.datetime(2026, 10, 22, tzinfo=dt.timezone.utc)
        self.write_activity()  # An unrelated observation after creation cannot matter.
        self.assertEqual(read_json(store._seek_path(publication)), {
            "version": ci_requests.SEEK_VERSION, "publication_id": publication, "entries": []})
        # The operator's fixed check: no_evidence=true / may_be_incomplete=false.
        # The ci_requests page is the offline source of truth for that shape.
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")), \
                patch.object(store, "_seek_certifiable",
                             side_effect=AssertionError("ledger certification used")), \
                patch.object(store, "_read", side_effect=AssertionError("dispatch read used")):
            page = store.matching_many({"head": ([publication], instant)})["head"]
        self.assertEqual(page, {"items": [], "incomplete": False})

    def test_creation_and_first_lookup_never_enumerate_ci_markers(self):
        # Establishing a brand-new publication's empty proof takes no scan of
        # unrelated CI requests, and its first lookup is served from that
        # proof without a scan either -- even when the shared scan budget is
        # already exhausted. (The retention collector may separately certify
        # other candidate publications during a write; that is not creation.)
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=100)
        store = CiRequests(self.project.root, policy)
        self.over_cap_ledger(store)  # Budget exhausted before any patched call.
        publication_id = "c" * 64
        instant = dt.datetime(2026, 10, 22, tzinfo=dt.timezone.utc)
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")), \
                patch.object(store, "_seek_certifiable",
                             side_effect=AssertionError("ledger certification used")), \
                patch.object(store, "_read", side_effect=AssertionError("dispatch read used")):
            self.assertTrue(store.establish_empty_at_creation(publication_id))
            self.assertEqual(read_json(store._seek_path(publication_id)), {
                "version": ci_requests.SEEK_VERSION, "publication_id": publication_id,
                "entries": []})
            page = store.matching([publication_id], not_before=instant)
        self.assertEqual(page, {"items": [], "incomplete": False})

    def test_first_dispatch_grows_creation_index_without_a_shared_scan(self):
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=100)
        store = CiRequests(self.project.root, policy)
        self.over_cap_ledger(store)
        publication = self.published_head()["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(identity, {
            "request_id": identity, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        entry = {"request_id": identity, "date": "2026-10-20"}
        self.assertEqual(read_json(store._seek_path(publication))["entries"], [entry])
        # A replay of creation is create-only: it cannot clobber a grown index.
        self.assertTrue(store.establish_empty_at_creation(publication))
        self.assertEqual(read_json(store._seek_path(publication))["entries"], [entry])
        self.assertFalse(store.establish_empty_at_creation("not-a-publication-id"))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")), \
                patch.object(store, "_seek_certifiable",
                             side_effect=AssertionError("ledger certification used")):
            page = store.matching_many(
                {"head": ([publication], dt.date(2026, 10, 20))})["head"]
        self.assertEqual(page, {"items": [identity], "incomplete": False})

    def test_indexless_legacy_publication_stays_incomplete_over_cap(self):
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=100)
        store = CiRequests(self.project.root, policy)
        self.over_cap_ledger(store)
        legacy = "9" * 64  # No creation-time index: a pre-mechanism publication.
        self.assertFalse(store._seek_path(legacy).exists())
        with patch.object(store, "_rows", wraps=store._rows) as scan:
            page = store.matching_many({"head": ([legacy], dt.date(2026, 1, 1))})["head"]
        scan.assert_called_once()
        self.assertEqual(page, {"items": [], "incomplete": True})
        self.assertFalse(store._seek_path(legacy).exists())

    def test_a_publication_seeded_ledger_has_a_stable_activity_identity(self):
        # Creation seeds the ledger directory but no request token exists yet.
        # Consumers of activity() must still get an identity that changes on
        # the first request, as it did before ledgers were seeded at creation.
        store = CiRequests(self.project.root)
        publication = self.published_head()["publication_id"]
        self.assertTrue(store.root.is_dir())
        self.assertFalse((self.project.root / ACTIVITY).exists())
        before = store.activity()
        self.assertEqual(before, store.activity())
        identity = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(identity, {
            "request_id": identity, "publication_id": publication, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"})
        self.assertNotEqual(store.activity(), before)

    def test_dispatch_racing_the_receipt_write_grows_the_empty_proof(self):
        # The receipt becomes readable before the empty proof is written. A
        # dispatch in that window must wait for the CI writer lock and grow
        # the proof, never be hidden by it. The over-cap ledger makes a
        # dispatch unindexable if it commits before the proof exists.
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=100)
        store = CiRequests(self.project.root, policy)
        self.over_cap_ledger(store)
        publication = Publication(self.project.root, "e" * 40, "2" * 64, "published",
                                  "push", projection=public_source_identity({}))
        publication_id = publication.id
        identity = request_id(publication_id, SHA, ["ci"])
        marker = {"request_id": identity, "publication_id": publication_id, "sha": SHA,
                  "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00"}
        in_window = threading.Event()
        window_done = threading.Event()
        problems = []
        real_write = Publication._write

        def write_with_race(publication_store, kind, record):
            result = real_write(publication_store, kind, record)
            if kind == "receipt" and publication_store.id == publication_id:
                if store._seek_path(publication_id).exists():
                    problems.append("proof existed before the receipt was committed")
                try:
                    Publication.read_receipt(self.project.root, publication_id)
                except Denied:
                    problems.append("receipt was not readable in the race window")
                in_window.set()
                if not window_done.wait(5):
                    problems.append("dispatch did not reach the writer window")
            return result

        def racing_dispatch():
            if not in_window.wait(5):
                problems.append("receipt write never signalled")
                window_done.set()
                return
            held = False
            try:
                with kernel_lock(store.lock, blocking=False, create=False):
                    held = True
                    problems.append("CI writer lock was free with the receipt readable")
            except Busy:
                pass
            if not held:
                # The writer owns the lock and will publish the empty proof
                # before this blocked dispatch can grow it.
                window_done.set()
            try:
                store.mark_dispatch(identity, marker)
            except Exception as exc:
                problems.append(f"racing dispatch failed: {exc!r}")
            if held:
                # The broken window: the marker commits before any proof.
                window_done.set()

        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        worker = threading.Thread(target=racing_dispatch, daemon=True)
        with patch.object(Publication, "_write", write_with_race):
            worker.start()
            try:
                publication.complete(intent, SHA,
                                     policy=PublicationEvidence(
                                         name_processing_limit=100, record_limit=100))
            finally:
                window_done.set()  # Release the writer if the worker stalled.
                worker.join(10)
        self.assertFalse(worker.is_alive(), "racing dispatch exceeded its time bound")
        self.assertEqual(problems, [])
        self.assertEqual(read_json(store._seek_path(publication_id))["entries"],
                         [{"request_id": identity, "date": "2026-10-20"}])
        self.assertEqual(store.matching([publication_id],
                                        not_before=dt.date(2026, 10, 20)),
                         {"items": [identity], "incomplete": False})

class ExactRequestStateTests(Fixture):
    """Bounded read-only exact-receipt CI request state."""

    def setUp(self):
        super().setUp()
        self.publication = Publication(self.project.root, "e" * 40, "c" * 64, "published", "push",
                                       projection=public_source_identity({}))
        intent, _ = self.publication.prepare("approval", "run")
        self.publication.mark_dispatch()
        self.receipt = self.publication.complete(intent, SHA)
        self.store = CiRequests(self.project.root, self.config.ci_requests)

    def _marker(self, identity, publication_id, sha, attempt=1):
        return {"request_id": identity, "publication_id": publication_id,
                "sha": sha, "workflows": ["ci"],
                "dispatched_at": f"2026-10-20T00:00:{attempt:02d}+00:00",
                **({"attempt": attempt} if attempt != 1 else {})}

    def _seek_files(self):
        seek = self.project.root / "evidence" / "ci-requests" / "seek"
        try:
            return sorted(path.name for path in seek.iterdir())
        except FileNotFoundError:
            return []

    def test_no_request_reports_not_requested(self):
        state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state, {"state": "not_requested", "request_ids": [], "truncated": False})

    def test_missing_index_reports_unknown_without_writing(self):
        before = self._seek_files()
        target = self.project.root / "evidence" / "ci-requests" / "seek" / f'{self.receipt["publication_id"]}.json'
        target.unlink()
        self.assertEqual(self._seek_files(), [name for name in before if name != target.name])
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state["state"], "unknown")
        self.assertEqual(state["request_ids"], [])
        # Read-only: the missing proof is never established here.
        self.assertFalse(target.exists())

    def test_unresolved_reports_identity(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.store.mark_dispatch(identity, self._marker(identity, self.receipt["publication_id"], SHA))
        state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state, {"state": "unresolved", "request_ids": [identity], "truncated": False})

    def test_not_dispatched_reports_identity(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.store.mark_dispatch(identity, self._marker(identity, self.receipt["publication_id"], SHA))
        self.store.record_outcome(identity, {
            "request_id": identity, "publication_id": self.receipt["publication_id"], "sha": SHA,
            "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
            "attempt": 1, "covered": [], "outcome": "not_dispatched",
            "reason_code": "pre_dispatch_refusal", "runs": [], "possibly_duplicate_spend": False})
        state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state, {"state": "not_dispatched", "request_ids": [identity], "truncated": False})

    def test_resolved_reports_identity(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.store.mark_dispatch(identity, self._marker(identity, self.receipt["publication_id"], SHA))
        self.store.record_outcome(identity, {
            "request_id": identity, "publication_id": self.receipt["publication_id"], "sha": SHA,
            "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
            "attempt": 1, "covered": [], "outcome": "dispatched",
            "runs": [{"workflow": "ci", "run_id": "r1", "head_sha": SHA, "url": "https://ci.invalid/1"}],
            "possibly_duplicate_spend": False})
        state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state, {"state": "resolved", "request_ids": [identity], "truncated": False})

    def test_wrong_sha_reports_not_requested(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.store.mark_dispatch(identity, self._marker(identity, self.receipt["publication_id"], SHA))
        state = self.store.exact_request_state(self.receipt["publication_id"], OTHER_SHA)
        self.assertEqual(state, {"state": "not_requested", "request_ids": [], "truncated": False})

    def test_invalid_marker_reports_unknown_never_not_requested(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.store.mark_dispatch(identity, self._marker(identity, self.receipt["publication_id"], SHA))
        path = self.project.root / "evidence" / "ci-requests" / f"{identity}.dispatch.json"
        bad = dict(self._marker(identity, self.receipt["publication_id"], SHA))
        bad["sha"] = OTHER_SHA
        path.write_text(json.dumps(bad))
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state["state"], "unknown")

    def test_invalid_outcome_reports_unknown(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        self.store.mark_dispatch(identity, self._marker(identity, self.receipt["publication_id"], SHA))
        self.store.record_outcome(identity, {
            "request_id": identity, "publication_id": self.receipt["publication_id"], "sha": SHA,
            "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
            "attempt": 1, "covered": [], "outcome": "not_dispatched",
            "reason_code": "pre_dispatch_refusal", "runs": [], "possibly_duplicate_spend": False})
        # Corrupt the outcome so validation fails but the marker still proves an attempt.
        path = self.project.root / "evidence" / "ci-requests" / f"{identity}.request.json"
        bad = json.loads(path.read_text())
        bad["reason_code"] = "bogus"
        path.write_text(json.dumps(bad))
        state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state["state"], "unknown")

    def test_pending_or_invalid_retirement_journal_reports_unknown(self):
        from mizu.ci_requests import SEEK_RETIRE, SEEK_VERSION
        path = self.project.root / "evidence" / "ci-requests" / "seek" / SEEK_RETIRE
        write_json(path, {"version": SEEK_VERSION,
                          "pending": [self.receipt["publication_id"]]})
        state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state["state"], "unknown")
        path.write_bytes(b"corrupt")
        state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state["state"], "unknown")

    def test_read_only_never_dispatches_or_calls_adapter(self):
        before = self._seek_files()
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")), \
             patch("mizu.vcs.read_via", side_effect=AssertionError("no adapter")), \
             patch("mizu.ci_requests.CiRequests.mark_dispatch", side_effect=AssertionError("no write")), \
             patch("mizu.ci_requests.CiRequests.record_outcome", side_effect=AssertionError("no write")):
            state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state["state"], "not_requested")
        self.assertEqual(self._seek_files(), before)

    def test_display_is_bounded_to_eight_newest(self):
        identities = []
        for attempt in range(1, 10):
            identity = request_id(self.receipt["publication_id"], SHA, ["ci"], attempt)
            marker = self._marker(identity, self.receipt["publication_id"], SHA, attempt=attempt)
            self.store.mark_dispatch(identity, marker)
            identities.append(identity)
        state = self.store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state["state"], "unresolved")
        self.assertEqual(len(state["request_ids"]), 8)
        self.assertTrue(state["truncated"])
        self.assertEqual(state["request_ids"], identities[-1:-9:-1])

    def test_pending_reservation_never_reports_not_requested(self):
        # No markers, but a valid pending reservation exists: absence cannot be proven.
        from mizu.ci_requests import RESERVE_VERSION, request_id
        pub = self.receipt["publication_id"]
        identity = request_id(pub, SHA, ["ci"])
        marker = self._marker(identity, pub, SHA)
        batch = request_id(pub, SHA, ["ci"])
        intent = {"version": RESERVE_VERSION, "batch": batch, "publication_id": pub,
                  "sha": SHA, "attempt": 1, "markers": [marker]}
        reserve_path = self.store._reserve_path(pub)
        reserve_path.parent.mkdir(parents=True, exist_ok=True)
        write_json(reserve_path, intent)
        before = self._seek_files()
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")), \
             patch("mizu.vcs.read_via", side_effect=AssertionError("no adapter")), \
             patch("mizu.ci_requests.CiRequests.mark_dispatch", side_effect=AssertionError("no write")), \
             patch("mizu.ci_requests.CiRequests.record_outcome", side_effect=AssertionError("no write")):
            state = self.store.exact_request_state(pub, SHA)
        self.assertEqual(state["state"], "unknown")
        self.assertEqual(state["request_ids"], [])
        self.assertTrue(reserve_path.exists())
        self.assertEqual(self._seek_files(), before)

    def test_invalid_reservation_never_reports_not_requested(self):
        pub = self.receipt["publication_id"]
        reserve_path = self.store._reserve_path(pub)
        reserve_path.parent.mkdir(parents=True, exist_ok=True)
        reserve_path.write_text("not-json")
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            state = self.store.exact_request_state(pub, SHA)
        self.assertEqual(state["state"], "unknown")
        self.assertNotEqual(state["state"], "not_requested")

    def test_reservation_with_matching_entry_reports_unknown_with_id(self):
        # A validated match plus a pending journal is still unknown (cannot prove completeness).
        from mizu.ci_requests import RESERVE_VERSION, request_id
        pub = self.receipt["publication_id"]
        identity = request_id(pub, SHA, ["ci"])
        self.store.mark_dispatch(identity, self._marker(identity, pub, SHA))
        marker = self._marker(identity, pub, SHA)
        batch = request_id(pub, SHA, ["ci"])
        intent = {"version": RESERVE_VERSION, "batch": batch, "publication_id": pub,
                  "sha": SHA, "attempt": 1, "markers": [marker]}
        reserve_path = self.store._reserve_path(pub)
        reserve_path.parent.mkdir(parents=True, exist_ok=True)
        write_json(reserve_path, intent)
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            state = self.store.exact_request_state(pub, SHA)
        self.assertEqual(state["state"], "unknown")
        self.assertIn(identity, state["request_ids"])

    def test_other_sha_reservation_still_blocks_not_requested(self):
        from mizu.ci_requests import RESERVE_VERSION, request_id
        pub = self.receipt["publication_id"]
        other_identity = request_id(pub, OTHER_SHA, ["ci"])
        other_marker = self._marker(other_identity, pub, OTHER_SHA)
        other_batch = request_id(pub, OTHER_SHA, ["ci"])
        intent = {"version": RESERVE_VERSION, "batch": other_batch, "publication_id": pub,
                  "sha": OTHER_SHA, "attempt": 1, "markers": [other_marker]}
        reserve_path = self.store._reserve_path(pub)
        reserve_path.parent.mkdir(parents=True, exist_ok=True)
        write_json(reserve_path, intent)
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            state = self.store.exact_request_state(pub, SHA)
        self.assertEqual(state["state"], "unknown")

    def test_mixed_resolved_unresolved_reports_unresolved_not_hidden(self):
        pub = self.receipt["publication_id"]
        first = request_id(pub, SHA, ["ci"], 1)
        second = request_id(pub, SHA, ["ci"], 2)
        self.store.mark_dispatch(first, self._marker(first, pub, SHA, attempt=1))
        self.store.mark_dispatch(second, self._marker(second, pub, SHA, attempt=2))
        self.store.record_outcome(second, {
            "request_id": second, "publication_id": pub, "sha": SHA,
            "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
            "attempt": 2, "covered": [], "outcome": "dispatched",
            "runs": [{"workflow": "ci", "run_id": "r1", "head_sha": SHA, "url": "https://ci.invalid/1"}],
            "possibly_duplicate_spend": False})
        state = self.store.exact_request_state(pub, SHA)
        # Unresolved pending work is never hidden by a sibling resolved entry.
        self.assertEqual(state["state"], "unresolved")
        self.assertIn(first, state["request_ids"])
        self.assertIn(second, state["request_ids"])

    def test_corrupt_sibling_forces_unknown_even_with_resolved(self):
        pub = self.receipt["publication_id"]
        first = request_id(pub, SHA, ["ci"], 1)
        second = request_id(pub, SHA, ["ci"], 2)
        self.store.mark_dispatch(first, self._marker(first, pub, SHA, attempt=1))
        self.store.mark_dispatch(second, self._marker(second, pub, SHA, attempt=2))
        self.store.record_outcome(first, {
            "request_id": first, "publication_id": pub, "sha": SHA,
            "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
            "attempt": 1, "covered": [], "outcome": "dispatched",
            "runs": [{"workflow": "ci", "run_id": "r1", "head_sha": SHA, "url": "https://ci.invalid/1"}],
            "possibly_duplicate_spend": False})
        # Corrupt the sibling marker so its SHA cannot be established; it could hide a match.
        path = self.project.root / "evidence" / "ci-requests" / f"{second}.dispatch.json"
        bad = dict(self._marker(second, pub, SHA, attempt=2))
        bad["sha"] = OTHER_SHA
        path.write_text(json.dumps(bad))
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            state = self.store.exact_request_state(pub, SHA)
        self.assertEqual(state["state"], "unknown")
        self.assertIn(first, state["request_ids"])

    def test_stale_index_date_forces_unknown_even_with_resolved(self):
        pub = self.receipt["publication_id"]
        identity = request_id(pub, SHA, ["ci"])
        self.store.mark_dispatch(identity, self._marker(identity, pub, SHA))
        self.store.record_outcome(identity, {
            "request_id": identity, "publication_id": pub, "sha": SHA,
            "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
            "attempt": 1, "covered": [], "outcome": "dispatched",
            "runs": [{"workflow": "ci", "run_id": "r1", "head_sha": SHA, "url": "https://ci.invalid/1"}],
            "possibly_duplicate_spend": False})
        # Stale the index date: the indexed entry no longer matches its marker.
        import json as _json
        seek_path = self.project.root / "evidence" / "ci-requests" / "seek" / f"{pub}.json"
        record = _json.loads(seek_path.read_text())
        record["entries"][0]["date"] = "2026-10-21"
        seek_path.write_text(_json.dumps(record))
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            state = self.store.exact_request_state(pub, SHA)
        self.assertEqual(state["state"], "unknown")

    def test_configured_record_limit_is_respected(self):
        pub = self.receipt["publication_id"]
        first = request_id(pub, SHA, ["ci"], 1)
        second = request_id(pub, SHA, ["ci"], 2)
        self.store.mark_dispatch(first, self._marker(first, pub, SHA, attempt=1))
        self.store.mark_dispatch(second, self._marker(second, pub, SHA, attempt=2))
        # Default policy sees both validated entries.
        default_state = self.store.exact_request_state(pub, SHA)
        self.assertEqual(default_state["state"], "unresolved")
        # A tight configured limit cannot describe the index, so it reports unknown.
        tight = CiRequests(self.project.root, CiRequestEvidence(record_limit=1, name_processing_limit=10000))
        with patch("mizu.ci_requests.CiRequests.daily", side_effect=AssertionError("no daily scan")):
            limited = tight.exact_request_state(pub, SHA)
        self.assertEqual(limited["state"], "unknown")
