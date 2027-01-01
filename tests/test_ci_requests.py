"""CI requests: one run per workflow at an exact published commit.

Offline only: the adapter is a local double, no provider, no publication.
"""
import dataclasses
import datetime as dt
import inspect
import json
import os
import sys
import threading
import uuid
from pathlib import Path
from unittest.mock import patch

from support import ci_binding, Fixture, ScriptDriver
from mizu_development import ci_requests
from mizu_development.ci_requests import (ACTIVITY, CI_DIAGNOSTIC_RECORD_BYTES, RECORD_BYTES,
                              CiRequests, _unresolved_summary, member_id, request_id)
from mizu_development.driver_config import EvidenceBounds
from mizu.kernel import Driver, invoke as kernel_invoke
from mizu.errors import Busy, Denied, LimitExceeded, ToolYieldExceeded
from mizu.fs import (canonical, digest, lock as kernel_lock, mkdir,
                     read_json, write_json)
from mizu.protocol import tool_definitions
from mizu.project import Project
from mizu_development.publication import Publication
from mizu.distribution import public_source_identity
from mizu import host_drivers
from mizu_development import vcs
from mizu_development import ci_dispatch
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
                "max_bytes": 524288}
    settings.update(extra)
    return settings


def ci_driver(settings):
    return Driver("ci_dispatch", tuple(settings["command"]),
                  settings.get("timeout_seconds", 20), settings.get("max_bytes", 524288),
                  "ci_dispatch_observations", settings.get("diagnostic_bytes", 0))


def ci_call(method, settings, publication, sha, calls, **kwargs):
    return method(ci_driver(settings), publication, sha, calls,
                  invoke=lambda request, **options: vcs.invoke(settings, request, **options),
                  **kwargs)


def runs(head_sha=SHA, workflow="ci", run_id="run-1"):
    return {"runs": [{"workflow": workflow, "run_id": run_id,
                      "head_sha": head_sha, "url": "https://ci.invalid/1"}]}


class PublicationFixture(Fixture):
    """Shared publication/receipt setup for CI request suites; holds no tests."""

    def setUp(self):
        super().setUp()
        self.publication = Publication(self.project.root, "e" * 40, "c" * 64, "published", "push",
                                       projection=public_source_identity({}))
        intent, _ = self.publication.prepare("approval", "run")
        self.publication.mark_dispatch()
        self.receipt = self.publication.complete(intent, SHA)


class CiRequestTests(PublicationFixture):
    def context(self, payload, settings=None, **extra):
        settings = settings or adapter_settings(payload, **extra)
        drivers = dict(self.config.drivers)
        drivers["ci_dispatch"] = ci_driver(settings)
        if settings.get("poll_enabled"):
            drivers["vcs_wait"] = Driver("vcs_wait", ("configured-wait-driver",),
                                         15, 524288, None, 0)
            settings = {**settings, "wait_driver": "vcs_wait"}
        config = dataclasses.replace(self.config, vcs=settings, drivers=drivers)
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

    def request_records(self):
        """Every durable CI request record; a refusal must leave none."""
        store = CiRequests(self.project.root)
        return sorted(store.root.glob("*.json")) if store.root.exists() else []

    def request(self, ctx, workflows=("ci",), attempt=None):
        args = {"publication_id": self.receipt["publication_id"],
                "workflows": list(workflows)}
        if attempt is not None:
            args["attempt"] = attempt
        return ctx.handle("vcs_request", args)

    def context_for_request_role(self, source, role_name):
        """Create a second request-capable role context over the same project."""
        role = source.config.roles[role_name]
        if "vcs_request" not in role.capabilities:
            role = dataclasses.replace(role, capabilities=(*role.capabilities, "vcs_request"))
        config = dataclasses.replace(source.config,
                                     roles={**source.config.roles, role_name: role})
        run = source.project.root / "runs" / uuid.uuid4().hex
        mkdir(run)
        return Context(config, source.project, role, run,
                       source.project.snapshots.get(), source.project.workspace)

    def test_active_index_marker_refuses_noncurrent_formats_without_rewrite(self):
        ledger = CiRequests(self.project.root)
        marker = ledger.root / ci_requests.SEEK_DIR / ci_requests.ACTIVE_INDEX_FILE
        mkdir(marker.parent)
        cases = (
            ({"version": 0}, "Unsupported CI active-index version 0; expected 1"),
            ({"version": "1"}, "Invalid CI active-index marker"),
            ({"version": 1, "extra": True}, "Invalid CI active-index marker"),
        )
        for record, message in cases:
            with self.subTest(record=record):
                write_json(marker, record)
                before = marker.read_bytes()
                with self.assertRaisesRegex(Denied, message):
                    list(ledger.active())
                self.assertEqual(marker.read_bytes(), before)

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
        page = self.project.kernel_queues.read("ci_dispatch_observations", "role:worker")
        self.assertEqual([row["body"]["outcome"] for row in page["messages"]], ["run"])
        self.assertEqual(page["messages"][0]["body"]["run_id"], "run-1")
        first_message = page["messages"][0]["id"]
        replay = self.request(ctx)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["request_id"], out["request_id"])
        self.assertEqual(replay["runs"], out["runs"])
        replayed_page = self.project.kernel_queues.read("ci_dispatch_observations", "role:worker")
        self.assertEqual([row["id"] for row in replayed_page["messages"]], [first_message])

    def test_request_does_not_dispatch_without_a_durable_requester_registration(self):
        ctx = self.context(runs())

        def invoke(config, name, request, *, cancel, before_invoke):
            before_invoke()
            raise AssertionError("provider invocation must not follow registration failure")

        path = self.project.root / "vcs-ci-conclusions-worker.json"
        damaged = '{"pending":[],"version":99}'
        path.write_text(damaged)
        with patch("mizu_development.vcs_request_tool.host_drivers.invoke", side_effect=invoke):
            with self.assertRaisesRegex(Denied, "version 99.*expected 1"):
                self.request(ctx)
            # Recovery may not assume the original requester is unknown and
            # transfer its conclusion when that role's record cannot be read.
            with self.assertRaisesRegex(Denied, "version 99.*expected 1"):
                self.request(self.context_for_request_role(ctx, "reviewer"))
        self.assertEqual(path.read_text(), damaged)
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        ledger = CiRequests(self.project.root)
        self.assertEqual(ledger.pending_batch(self.receipt["publication_id"]), identity)
        self.assertIsNone(ledger.outcome(identity))

    def test_replaying_a_consumed_conclusion_does_not_reenroll_or_transfer_it(self):
        from mizu_development.ci_conclusions import deliverable, note_pending, read_pending

        ctx = self.context(runs())
        first = self.request(ctx)
        identity = first["outcomes"][0]["request_id"]
        ledger = CiRequests(self.project.root, ctx.config.ci_requests)
        batch = next(row for row in ledger.exact_batches(self.receipt["publication_id"], SHA)
                     if row["request_id"] == first["request_id"])
        ledger.observe(batch, {"runs": [{"run_id": "run-1", "sha": SHA,
                                         "status": "completed", "conclusion": "success"}]})

        # A candidate filtered out by the opening cannot earn delivery credit.
        omitted = "b" * 64
        note_pending(self.project, "worker", [omitted])
        candidates = deliverable(self.project, ctx.config, "worker")
        candidates.append({**candidates[0], "request_id": omitted, "workflow": ""})
        driver = ScriptDriver()
        with patch("mizu_development.ci_conclusions.deliverable", return_value=candidates):
            Engine(ctx.config, driver=driver).run(self.project, "worker")
        wake = json.loads(driver.calls[0][1])["external_check_wake"]
        self.assertEqual([(row["request_id"], row["conclusion"]) for row in wake["conclusions"]],
                         [(identity, "success")])
        self.assertEqual(read_pending(self.project, "worker"), [omitted])

        replay_ctx = self.context_for_request_role(ctx, "reviewer")
        replay_config = replay_ctx.config
        replay = self.request(replay_ctx)
        self.assertTrue(replay["replayed"])
        self.assertEqual(read_pending(self.project, "worker"), [omitted])
        self.assertEqual(read_pending(self.project, "reviewer"), [])
        self.assertEqual(deliverable(self.project, replay_config, "worker"), [])
        self.assertEqual(deliverable(self.project, replay_config, "reviewer"), [])

    def test_unresolved_replay_keeps_the_original_requester(self):
        from mizu_development.ci_conclusions import read_pending

        ctx = self.context({"outcome": "unknown"})
        first = self.request(ctx)
        identity = first["outcomes"][0]["request_id"]
        self.assertEqual(first["outcomes"][0]["outcome"], "unknown")
        self.assertEqual(read_pending(self.project, "worker"), [identity])

        replay_ctx = self.context_for_request_role(ctx, "reviewer")
        run = {"workflow": "ci", "run_id": "run-1", "head_sha": SHA,
               "url": "https://ci.invalid/1"}
        response = [{"workflow": "ci", "attempt": 1, "request_id": identity,
                     "outcome": "run", "run": run}]
        with patch("mizu_development.ci_dispatch.reconcile_runs_via",
                   return_value=response):
            replay = self.request(replay_ctx)
        self.assertTrue(replay["replayed"])
        self.assertEqual(read_pending(self.project, "worker"), [identity])
        self.assertEqual(read_pending(self.project, "reviewer"), [])

    def test_partial_queue_projection_repairs_on_exact_replay(self):
        payload = {"runs": [
            {"workflow": "ci", "run_id": "run-ci", "head_sha": SHA},
            {"workflow": "lint", "run_id": "run-lint", "head_sha": SHA},
        ]}
        ctx = self.context(payload)
        original_report = host_drivers.report
        appended = []

        def fail_second(config, project, driver_name, body, *, id):
            appended.append(body["workflow"])
            if len(appended) == 2:
                raise Denied("queue projection interrupted")
            return original_report(config, project, driver_name, body, id=id)

        with patch("mizu_development.vcs_request_tool.host_drivers.report",
                   side_effect=fail_second):
            with self.assertRaisesRegex(Denied, "projection interrupted"):
                self.request(ctx, workflows=("ci", "lint"))
        store = CiRequests(self.project.root)
        publication = self.receipt["publication_id"]
        batch = request_id(publication, SHA, ["ci", "lint"])
        identities = [member_id(request_id(publication, SHA, [name]), batch)
                      for name in ("ci", "lint")]
        self.assertEqual([store.outcome(identity)["runs"][0]["run_id"]
                          for identity in identities], ["run-ci", "run-lint"])
        first = self.project.kernel_queues.read("ci_dispatch_observations", "role:worker")
        self.assertEqual([row["body"]["workflow"] for row in first["messages"]], ["ci"])

        with patch("mizu.kernel.invoke") as dispatch:
            result = self.request(ctx, workflows=("ci", "lint"))
        dispatch.assert_not_called()
        self.assertTrue(result["replayed"])
        repaired = self.project.kernel_queues.read("ci_dispatch_observations", "role:worker")
        self.assertEqual([row["body"]["workflow"] for row in repaired["messages"]], ["ci", "lint"])
        self.assertEqual([row["body"]["run_id"] for row in repaired["messages"]],
                         ["run-ci", "run-lint"])

    def publish_snapshot(self, snapshot, source, branch="published"):
        publication = Publication(self.project.root, source, snapshot["code_digest"],
                                  branch, "push", projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        return publication.complete(intent, SHA)

    def refusal_then_run(self, refused, run_id="run-2"):
        """An adapter that refuses one publication and runs any other."""
        code = ("import sys,json\n"
                "request = json.load(sys.stdin)\n"
                "workflow = request['workflows'][0]\n"
                f"refused = {refused!r}\n"
                "if request['publication_id'] == refused:\n"
                "    row = {**workflow, 'outcome': 'not_dispatched', 'reason_code':"
                " 'pre_dispatch_refusal', 'diagnostic': 'not head'}\n"
                "else:\n"
                f"    row = {{**workflow, 'outcome': 'run', 'run': {{'workflow': 'ci',"
                f" 'run_id': {run_id!r}, 'head_sha': request['sha'], 'url': 'https://ci.invalid/2'}}}}\n"
                "print(json.dumps({'publication_id': request['publication_id'],"
                " 'sha': request['sha'], 'outcomes': [row]}))\n")
        return {"command": [sys.executable, "-c", code], "timeout_seconds": 5,
                "max_bytes": 524288}

    def test_a_branch_target_requests_its_current_head(self):
        ctx = self.context(runs())
        branch = self.receipt["branch"]
        out = ctx.handle("vcs_request", {"branch": branch, "workflows": ["ci"]})
        self.assertEqual(out["publication_id"], self.receipt["publication_id"])
        self.assertEqual(out["sha"], SHA)
        self.assertEqual(out["runs"][0]["run_id"], "run-1")
        # The same head replays instead of spending another run.
        again = ctx.handle("vcs_request", {"branch": branch, "workflows": ["ci"]})
        self.assertTrue(again["replayed"])
        # One target only, and a branch must have a recorded publication.
        for args in ({"branch": branch, "publication_id": self.receipt["publication_id"]},
                     {"branch": branch, "snapshot_id": self.project.snapshots.get()["id"]},
                     {"branch": "nowhere"}):
            with self.assertRaises(Denied):
                ctx.handle("vcs_request", {**args, "workflows": ["ci"]})

    def test_a_branch_target_retries_once_when_the_head_moves(self):
        later = self.publish_snapshot(self.project.snapshots.get(), "f" * 40)
        ctx = self.context(None, settings=self.refusal_then_run(later["publication_id"]))
        real = Publication.list_receipts.__func__
        calls = []

        def resolve_once_stale(cls, root, **kwargs):
            calls.append(kwargs["branch"])
            # The first resolution names a head that is refused on dispatch.
            if len(calls) == 1:
                return {"publications": [later], "total": 1, "truncated": False,
                        "scan_stopped": False, "next_cursor": None}
            return real(cls, root, **kwargs)

        with patch.object(Publication, "list_receipts", classmethod(resolve_once_stale)):
            out = ctx.handle("vcs_request", {"branch": self.receipt["branch"],
                                             "workflows": ["ci"]})
        self.assertEqual(len(calls), 2)
        self.assertEqual(out["publication_id"], self.receipt["publication_id"])
        self.assertEqual(out["runs"][0]["run_id"], "run-2")
        # The refused attempt stays durably recorded as not dispatched.
        refused = CiRequests(self.project.root).outcome(
            request_id(later["publication_id"], SHA, ["ci"]))
        self.assertEqual(refused["reason_code"], "pre_dispatch_refusal")

    def test_a_snapshot_names_its_unique_publication(self):
        snapshot = self.project.snapshots.get()
        receipt = self.publish_snapshot(snapshot, "f" * 40)
        ctx = self.context(runs())
        # An unrelated receipt already fills a one-record discovery scan.
        ctx.config = dataclasses.replace(ctx.config, publication_evidence=EvidenceBounds(record_limit=1))
        out = ctx.handle("vcs_request", {"snapshot_id": snapshot["id"], "workflows": ["ci"]})
        self.assertEqual(out["publication_id"], receipt["publication_id"])
        self.assertEqual(out["sha"], SHA)

    def test_snapshot_publication_must_be_unique_present_and_exclusive(self):
        snapshot = self.project.snapshots.get()
        ctx = self.context(runs())
        args = {"snapshot_id": snapshot["id"], "workflows": ["ci"]}
        # No recorded publication for this code yet.
        self.assert_request_refused(ctx, args)
        # Both locators, or neither, are refused.
        self.assert_request_refused(ctx, {**args, "publication_id": self.receipt["publication_id"]})
        self.assert_request_refused(ctx, {"workflows": ["ci"]})
        # Two publications of the same code are ambiguous.
        self.publish_snapshot(snapshot, "f" * 40)
        self.publish_snapshot(snapshot, "e" * 40)
        self.assert_request_refused(ctx, args)
        # A unique key on another branch cannot override an ambiguous key.
        self.publish_snapshot(snapshot, "d" * 40, branch="other")
        self.assert_request_refused(ctx, args)

    def pending_marker(self, **fields):
        fields = {"attempt": 1, "covered": [], **fields}
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"], fields["attempt"])
        store = CiRequests(self.project.root, self.config.ci_requests)
        marker = {**ci_binding(identity, self.receipt["publication_id"]),
                  "sha": SHA, "workflows": ["ci"],
                  "dispatched_at": "2026-10-20T00:00:00+00:00", **fields}
        store.mark_dispatch(identity, marker)
        return store, identity, marker

    def test_retirement_witness_blocks_new_ci_and_stale_witness_does_not(self):
        publication = self.receipt["publication_id"]
        receipt_store = Publication._receipt_store_for_id(self.project.root, publication)
        index = Publication._read_key_index(receipt_store, self.config.publication_evidence)
        entry = next(row for row in index["entries"] if row["publication_id"] == publication)
        receipt_path = receipt_store.path("receipt")
        receipt_bytes = receipt_path.read_bytes()
        receipt_path.unlink()
        store = CiRequests(self.project.root, self.config.ci_requests)
        Publication.retire_seek(receipt_store, store, entry)
        self.assertIsNotNone(Publication.retired_entry(self.project.root, publication))

        identity = request_id(publication, SHA, ["ci"])
        marker = {**ci_binding(identity, publication), "sha": SHA,
                  "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00",
                  "attempt": 1, "covered": []}
        with self.assertRaisesRegex(Denied, "retired publication"):
            store.mark_workflows([marker])

        # If the deterministic receipt ID is live again, its old tombstone is
        # not evidence about the new generation.
        receipt_path.write_bytes(receipt_bytes)
        with kernel_lock(store.lock):
            store._establish_empty_locked(publication)
        self.assertIsNone(Publication.retired_entry(self.project.root, publication))
        store.mark_workflows([marker])

    def test_colliding_historical_actions_replay_separately_and_both_gate_retry(self):
        store, single, marker = self.pending_marker()
        pub = marker["publication_id"]
        names = ["ci", "lint"]
        batch = request_id(pub, SHA, names)
        refusal = {"outcome": "not_dispatched", "reason_code": "provider_rejected"}
        self.request(self.context(refusal))
        # Neither the singleton nor a grouped member can be relabelled as a
        # second attempt.
        members = {}
        for name in names:
            key = request_id(pub, SHA, [name])
            identity = digest(canonical({"batch": batch, "singleton": key}))
            members[name] = identity
            store.mark_dispatch(identity, dict(marker, request_id=identity, workflows=[name],
                                               batch_id=batch, batch_workflows=names))
        expected = {single, *members.values()}
        self.assertEqual({row["request_id"] for row in store.page()["items"]}, expected)
        self.assertEqual(set(store.exact_request_state(pub, SHA)["request_ids"]), expected)
        self.assertTrue(store.prior_spend_possible(pub, SHA, "ci", 2))
        with patch("mizu.kernel.invoke") as invoke:
            self.assertTrue(self.request(self.context({}))["replayed"])
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context({}), attempt=2)
            with self.assertRaisesRegex(Denied, "separately"):
                self.request(self.context({}), ["ci", "other"])
            # An otherwise well-formed proof that lost just the colliding
            # member must not turn the singleton refusal into permission.
            path = store._seek_path(pub)
            proof = read_json(path)
            write_json(path, dict(proof, entries=[entry for entry in proof["entries"]
                                                  if entry["request_id"] != members["ci"]]))
            for attempt in (1, 2):
                with self.assertRaisesRegex(Denied, "seek"):
                    self.request(self.context({}), attempt=attempt)
            write_json(path, proof)
        invoke.assert_not_called()
        with patch("mizu.kernel.invoke", wraps=kernel_invoke) as invoke:
            replay = self.request(self.context(refusal), names)
        self.assertEqual([call.args[1]["op"] for call in invoke.call_args_list], ["reconcile_runs"])
        self.assertEqual(invoke.call_args.args[1]["workflows"],
                         [{"workflow": name, "request_id": members[name], "attempt": 1} for name in names])
        self.assertEqual([row["request_id"] for row in replay["outcomes"]], list(members.values()))
        self.assertEqual(store.outcome(members["ci"])["outcome"], "not_dispatched")
        # A single spending action still blocks retry, even with a clean peer.
        path = store._path(members["ci"], "request")
        clean = read_json(path)
        spent = {key: value for key, value in clean.items() if key not in refusal}
        write_json(path, {**spent, **runs()})
        self.assertEqual(store.outcome(members["ci"])["runs"], runs()["runs"])
        retry = {**marker, **ci_binding(request_id(pub, SHA, ["ci"], 2), pub), "attempt": 2}
        with self.assertRaisesRegex(Denied, "preceding"):
            store.mark_workflows([retry])  # locked gate, independent of handler preflight
        write_json(path, clean)
        self.assertFalse(self.request(self.context(runs()), attempt=2)["replayed"])

    def test_grouped_subset_reconciles_under_member_identity(self):
        pub = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        batch = request_id(pub, SHA, ["ci", "lint"])
        for name in ("ci", "lint"):
            key = request_id(pub, SHA, [name])
            identity = ci_requests.member_id(key, batch)
            marker = {**ci_binding(identity, pub), "sha": SHA,
                      "workflows": [name], "batch_id": batch, "batch_workflows": ["ci", "lint"],
                      "attempt": 1, "covered": [], "dispatched_at": "2026-10-20T00:00:00+00:00"}
            with self.assertRaisesRegex(Denied, "Invalid CI dispatch marker"):
                store.mark_dispatch(key, dict(marker, request_id=key))
            store.mark_dispatch(identity, marker)
        with patch("mizu.kernel.invoke", wraps=kernel_invoke) as invoke:
            result = self.request(self.context(runs(workflow="lint")), ["lint"])
        self.assertTrue(result["replayed"])
        self.assertEqual(invoke.call_args.args[1]["op"], "reconcile_runs")
        self.assertEqual(invoke.call_args.args[1]["workflows"][0]["request_id"], identity)
        self.assertEqual(result["outcomes"][0]["request_id"], identity)
        self.assertEqual(store.outcome(identity)["runs"], result["runs"])
        self.assertIsNone(store.dispatched(key))

    def test_superseded_provider_records_fail_closed(self):
        original = "f" * 64
        pub = self.receipt["publication_id"]
        store, identity, marker = self.pending_marker()
        old_singleton = {**marker, "provider_publication_id": original,
                         "provider_request_id": request_id(original, SHA, ["ci"])}
        self.assertIsNone(_unresolved_summary(old_singleton, identity))
        retry_id = request_id(pub, SHA, ["ci"], 2)
        retry_marker = {**marker, "request_id": retry_id, "attempt": 2,
                        "retry_after_unresolved": [["f" * 64, 1]]}
        self.assertIsNotNone(_unresolved_summary(retry_marker, retry_id))
        self.assertIsNone(_unresolved_summary(
            {**retry_marker, "retry_after_unresolved": [["f" * 64, 1], ["e" * 64, 1]]},
            retry_id))
        marker_path = store._path(identity, "dispatch")
        marker_path.write_text(json.dumps(old_singleton), encoding="utf-8")
        with patch("mizu.kernel.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "Invalid indexed CI dispatch marker"):
                self.request(self.context({}))
            invoke.assert_not_called()
        for read in (lambda: store.dispatched(identity),
                     lambda: store.attempt_records(identity)):
            with self.assertRaisesRegex(Denied, "Invalid CI dispatch marker"):
                read()
        names = ["ci", "lint"]
        batch = request_id(pub, SHA, names)
        lint_id = ci_requests.member_id(request_id(pub, SHA, ["lint"]), batch)
        grouped = {**ci_binding(lint_id, pub), "sha": SHA, "workflows": ["lint"],
                   "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1,
                   "covered": [], "batch_id": batch, "batch_workflows": names,
                   "provider_publication_id": original,
                   "provider_request_id": ci_requests.member_id(
                       request_id(original, SHA, ["lint"]),
                       request_id(original, SHA, names))}
        self.assertIsNone(_unresolved_summary(grouped, lint_id))
        with self.assertRaisesRegex(Denied, "Invalid CI dispatch marker"):
            store.mark_dispatch(lint_id, grouped)
        outcome = {**{key: value for key, value in marker.items() if key != "dispatched_at"},
                   "requested_at": "2026-10-20T00:00:00+00:00", "runs": [],
                   "outcome": "not_dispatched", "reason_code": "provider_rejected",
                   "provider_publication_id": original, "provider_request_id": identity}
        marker_path.write_text(json.dumps(marker), encoding="utf-8")
        write_json(store._path(identity, "request"), outcome)
        with self.assertRaisesRegex(Denied, "Invalid or unbound CI request outcome"):
            store.outcome(identity)

    def test_missing_or_invalid_proof_blocks_dispatch_and_reconciliation(self):
        store, identity, _ = self.pending_marker()
        ctx = self.context(runs())
        pub = self.receipt["publication_id"]
        path = store._seek_path(pub)
        path.unlink()
        with patch.object(CiRequests, "_rows", side_effect=AssertionError("shared scan")), \
                patch("mizu_development.vcs.run", side_effect=AssertionError("adapter called")):
            for damaged in (False, True):
                if damaged:
                    path.write_bytes(b"{}")
                for workflow in ("lint", "ci"):
                    with self.assertRaisesRegex(Denied, "CI request seek"):
                        self.request(ctx, [workflow])
                self.assertEqual(store.matching([pub], not_before=dt.date.min),
                                 {"items": [], "incomplete": True})
                self.assertEqual(store.exact_request_state(pub, SHA)["state"], "unknown")
                self.assertIsNone(store.pending_batch(pub))
                self.assertIsNone(store.outcome(identity))
                self.assertEqual(path.exists(), damaged)

    def test_batch_capacity_is_checked_before_reservation(self):
        ctx = self.context(runs())
        store = CiRequests(self.project.root)
        pub = self.receipt["publication_id"]
        with patch("mizu_development.vcs.run", side_effect=AssertionError("adapter called")):
            with patch.object(ctx, "config", dataclasses.replace(
                    ctx.config, ci_requests=EvidenceBounds(record_limit=1))):
                with self.assertRaisesRegex(Denied, "record limit"):
                    self.request(ctx, ["ci", "lint"])
            with patch.object(ci_requests, "SEEK_BYTES", store._seek_path(pub).stat().st_size):
                with self.assertRaisesRegex(LimitExceeded, "byte bound"):
                    self.request(ctx, ["ci", "lint"])
        self.assertEqual(store.require_proof(pub), [])
        self.assertIsNone(store.pending_batch(pub))
        self.assertEqual(list(store.root.glob("*.dispatch.json")), [])

    def test_reconciliation_binds_runs_without_dispatch_and_replays(self):
        store, identity, marker = self.pending_marker()
        ctx = self.context({**runs(), "request_id": identity, "attempt": 1})
        with patch("mizu_development.ci_dispatch.request_runs_via") as dispatch, \
                patch("mizu.kernel.invoke", wraps=kernel_invoke) as invoke:
            result = self.request(ctx)
        dispatch.assert_not_called()
        self.assertEqual(invoke.call_args.args[1], {
            "op": "reconcile_runs", "publication_id": self.receipt["publication_id"],
            "sha": SHA, "workflows": [{"workflow": "ci", "request_id": identity, "attempt": 1}]})
        self.assertEqual(result["runs"], runs()["runs"])
        self.assertEqual(store.dispatched(identity), marker)
        self.assertEqual(store.daily()["days"][0]["items"][0]["state"], "resolved")
        with patch("mizu.kernel.invoke") as invoke:
            self.assertEqual(self.request(ctx), result)
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(ctx, attempt=2)
            store._seek_path(self.receipt["publication_id"]).unlink()
            with self.assertRaisesRegex(Denied, "seek proof"):
                self.request(ctx)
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
                    patch("mizu_development.ci_dispatch.request_runs_via") as dispatch, \
                    patch("mizu.kernel.invoke", **({"side_effect": payload} if isinstance(payload, Exception)
                                              else {"return_value": payload})):
                ctx = self.context({})
                with patch("mizu_development.vcs_request_tool.now", return_value="2036-10-21T00:00:00+00:00"):
                    with self.assertRaises(Denied):
                        self.request(ctx)
                    with self.assertRaisesRegex(Denied, "preceding"):
                        self.request(ctx, attempt=2)
                dispatch.assert_not_called()
                self.assertIsNone(store.outcome(identity))
                self.assertEqual(store.dispatched(identity), marker)
                self.assertFalse(store._path(identity, "request").exists())
                self.assertIsNone(store.dispatched(request_id(self.receipt["publication_id"],
                                                             SHA, ["ci"], 2)))
                self.assertEqual(store.daily()["days"][0]["items"][0]["state"], "unresolved")

    def test_no_dispatch_allows_one_idempotent_next_attempt(self):
        for case in ("reconciled pending", "recorded no_dispatch"):
            with self.subTest(case=case):
                self.setUp()
                publication = self.receipt["publication_id"]
                identity = request_id(publication, SHA, ["ci"])
                if case == "reconciled pending":
                    store, identity, _ = self.pending_marker()
                    ctx = self.context({"outcome": "not_dispatched", "request_id": identity,
                                        "attempt": 1, "reason_code": "provider_rejected"})
                    with patch("mizu_development.ci_dispatch.request_runs_via") as dispatch:
                        result = self.request(ctx)
                    dispatch.assert_not_called()
                    self.assertEqual(result["reason_code"], "provider_rejected")
                    self.assertEqual(store.outcome(identity)["outcome"], "not_dispatched")
                    second = self.request(self.context(runs()), attempt=2)
                    self.assertNotIn("possibly_duplicate_spend", second)
                    self.assertNotIn("possibly_duplicate_spend",
                                     store.dispatched(second["request_id"]))
                    self.assertTrue(self.request(self.context({}), attempt=2)["replayed"])
                    continue
                with self.assertRaises(Denied):
                    self.request(self.context(runs()), attempt=2)
                store = CiRequests(self.project.root)
                self.assertIsNone(store.dispatched(identity))
                self.request(self.context({"outcome": "not_dispatched", "request_id": identity,
                                          "attempt": 1, "reason_code": "provider_rejected"}))
                second_id = request_id(publication, SHA, ["ci"], 2)
                second = self.request(self.context(runs()), attempt=2)
                self.assertEqual(second["request_id"], second_id)
                self.assertEqual(second["attempt"], 2)
                rows = [row for day in store.daily()["days"] for row in day["items"]]
                self.assertEqual({(row["attempt"], row["state"]) for row in rows},
                                 {(1, "not_dispatched"), (2, "resolved")})
                self.assertTrue(self.request(self.context(runs()), attempt=2)["replayed"])
                with self.assertRaises(Denied):
                    self.request(self.context(runs()), attempt=3)

    def test_unknown_diagnostic_is_returned_but_does_not_settle_the_attempt(self):
        store, identity, marker = self.pending_marker()
        payload = {"outcome": "unknown", "request_id": identity, "attempt": 1,
                   "diagnostic": "abcdefgh"}
        ctx = self.context(payload, diagnostic_bytes=4)
        with patch("mizu_development.ci_dispatch.request_runs_via") as dispatch:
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
        with patch("mizu_development.ci_dispatch.request_runs_via") as dispatch:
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
        # An empty caller-supplied list does not authorize the recorded waits.
        ctx = self.context({**runs(), "request_id": identity, "attempt": 1}, poll_enabled=True,
                           drop=("work_items_transition",))
        with patch("mizu_development.ci_dispatch.request_runs_via") as dispatch:
            result = self.request(ctx)
            self.assertEqual(result["coverage"]["refused"], [covered["id"]])
            self.assertEqual(self.project.work_items.get(covered["id"])["status"], "open")
            ctx = self.context(runs(), poll_enabled=True)
            result = self.request_covered(ctx, [other])
        dispatch.assert_not_called()
        self.assertEqual(result["coverage"]["not_applied"], [other["id"]])
        item = self.project.work_items.get(covered["id"])
        self.assertEqual((item["status"], item["rev"], item["holder"]), ("blocked", 2, "worker"))
        self.assertEqual(item["wait"]["sha"], SHA)
        self.assertEqual(self.project.work_items.get(other["id"])["status"], "open")

    def test_exact_adapter_outcomes_are_never_replaced(self):
        for workflow, expected in (("ci", None), ("rejected", "not_dispatched")):
            with self.subTest(outcome=expected):
                identity = request_id(self.receipt["publication_id"], SHA, [workflow])
                payload = runs() if expected is None else {
                    "outcome": expected, "request_id": identity, "attempt": 1,
                    "reason_code": "provider_rejected"}
                ctx = self.context(payload)
                result = self.request(ctx, workflows=[workflow])
                with patch("mizu.kernel.invoke") as invoke:
                    replay = self.request(ctx, workflows=[workflow])
                invoke.assert_not_called()
                self.assertEqual(replay, {**result, "replayed": True})
                self.assertNotIn("possibly_duplicate_spend", replay)

    def test_invalid_marker_or_existing_outcome_cannot_be_reconciled(self):
        store, identity, marker = self.pending_marker()
        marker_path = store._path(identity, "dispatch")
        for changes in ({"dispatched_at": "2026-10-20T00:00:00"},
                        {"request_id": "0" * 64}, {"attempt": True},
                        {"covered": None}, {"covered": [{"id": "x", "rev": 1}]},
                        {"possibly_duplicate_spend": True}, {"extra": 1}):
            with self.subTest(changes=changes), patch("mizu.kernel.invoke") as invoke:
                marker_path.write_text(json.dumps({**marker, **changes}))
                with self.assertRaises(Denied):
                    self.request(self.context(runs()))
                invoke.assert_not_called()
        marker_path.write_text(json.dumps(marker))
        outcome_path = store._path(identity, "request")
        retired_outcome = {key: value for key, value in marker.items() if key != "dispatched_at"}
        retired_outcome.update(requested_at="2026-10-20T00:01:00+00:00",
                               outcome="not_dispatched", reason_code="provider_rejected",
                               runs=[], possibly_duplicate_spend=False)
        for raw in ('{', json.dumps({"outcome": "unknown"}), json.dumps(retired_outcome)):
            outcome_path.write_text(raw)
            with patch("mizu.kernel.invoke") as invoke:
                with self.assertRaises(Denied):
                    self.request(self.context(runs()))
                invoke.assert_not_called()
            self.assertEqual(outcome_path.read_text(), raw)

    def test_attempt_three_requires_every_prior_no_spend(self):
        # Attempt 3 checks attempts 1 and 2; any run, unknown, missing or corrupt
        # history refuses spend without invoking the adapter.
        publication = self.receipt["publication_id"]
        # Healthy chain: 1 and 2 both prove no spend, so 3 is eligible.
        first = request_id(publication, SHA, ["ci"])
        second = request_id(publication, SHA, ["ci"], 2)
        third = request_id(publication, SHA, ["ci"], 3)
        store = CiRequests(self.project.root)
        for identity, attempt in ((first, 1), (second, 2)):
            marker = {**ci_binding(identity, publication),
                      "sha": SHA, "workflows": ["ci"],
                      "dispatched_at": "2026-10-20T00:00:00+00:00", "covered": [], "attempt": attempt}
            store.mark_dispatch(identity, marker)
            record = {key: value for key, value in marker.items() if key != "dispatched_at"}
            record.update(outcome="not_dispatched", reason_code="provider_rejected",
                          runs=[], requested_at="2026-10-21T00:00:00+00:00")
            store.record_outcome(identity, record)
        # A missing sibling history must also prevent reserving the eligible workflow.
        before = self.request_records()
        with patch("mizu.kernel.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "'lint'.*preceding"):
                self.request(self.context({}), workflows=("ci", "lint"), attempt=3)
            invoke.assert_not_called()
        self.assertEqual(self.request_records(), before)
        payload = {"outcome": "not_dispatched", "request_id": third,
                   "attempt": 3, "reason_code": "provider_rejected"}
        tight = CiRequests(self.project.root, EvidenceBounds(record_limit=1))
        tight.require_prior_attempts_for_retry(publication, SHA, "ci", 3)
        result = self.request(self.context(payload), attempt=3)
        self.assertEqual(result["outcome"], "not_dispatched")
        for proof in (result, store.dispatched(third), store.outcome(third)):
            self.assertNotIn("possibly_duplicate_spend", proof)
        # Corrupt and missing histories refuse attempt 4.
        fourth = request_id(publication, SHA, ["ci"], 4)
        for problem in ("corrupt", "missing"):
            with self.subTest(problem=problem):
                if problem == "corrupt":
                    store._path(first, "request").write_text("{not json")
                else:
                    store._path(first, "request").unlink()
                    store._path(first, "dispatch").unlink()
                with patch("mizu.kernel.invoke") as invoke, \
                        patch("mizu_development.ci_dispatch.request_runs_via") as dispatch:
                    with self.assertRaisesRegex(Denied, "preceding"):
                        self.request(self.context(runs()), attempt=4)
                    dispatch.assert_not_called()
                invoke.assert_not_called()
                self.assertIsNone(store.dispatched(fourth))

    def test_incomplete_or_unreadable_prior_history_blocks_retry(self):
        store, first_id, _ = self.pending_marker()
        _, second_id, second = self.pending_marker(attempt=2)
        no_spend = {key: value for key, value in second.items() if key != "dispatched_at"}
        no_spend.update(outcome="not_dispatched", reason_code="provider_rejected",
                        runs=[], requested_at="2026-10-21T00:00:00+00:00")
        store.record_outcome(second_id, no_spend)
        first_no_spend = {**no_spend, "request_id": first_id, "attempt": 1}
        for problem in ("unreadable", "invalid", "missing"):
            with self.subTest(problem=problem):
                path = store._path(first_id, "request")
                if problem == "missing":
                    path.unlink()
                    store._path(first_id, "dispatch").unlink()
                else:
                    path.write_text("invalid json" if problem == "unreadable" else json.dumps(
                        {**first_no_spend, "sha": OTHER_SHA}))
                self.assertTrue(store.prior_spend_possible(
                    self.receipt["publication_id"], SHA, "ci", 3))

    def test_unresolved_first_attempt_blocks_later_spend_without_activity(self):
        # An unresolved first attempt blocks the third before any dispatch, so
        # no new marker, activity or adapter call is created.
        store, first_id, first = self.pending_marker()
        _, second_id, marker = self.pending_marker(attempt=2)
        record = {key: value for key, value in marker.items() if key != "dispatched_at"}
        record.update(outcome="not_dispatched", reason_code="provider_rejected",
                      runs=[], requested_at="2026-10-21T00:00:00+00:00")
        store.record_outcome(second_id, record)
        third_id = request_id(self.receipt["publication_id"], SHA, ["ci"], 3)
        with patch("mizu.kernel.invoke") as invoke, \
                patch("mizu_development.ci_dispatch.request_runs_via") as dispatch:
            ctx = self.context({"malformed": True})
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(ctx, attempt=3)
            dispatch.assert_not_called()
        invoke.assert_not_called()
        self.assertIsNone(store.dispatched(third_id))
        self.assertEqual(ctx.run_evidence()["ci_requests"]["total"], 0)
        # A run established later still blocks spend despite a clean attempt 2.
        self.request(self.context({**runs(), "request_id": first_id, "attempt": 1}))
        with patch("mizu.kernel.invoke") as invoke, self.assertRaisesRegex(Denied, "preceding"):
            self.request(self.context({}), attempt=3)
        invoke.assert_not_called()
        self.assertEqual(store.dispatched(first_id), first)
        self.assertEqual(store.outcome(second_id), record)

    def test_configured_retry_keeps_late_runs_with_their_original_attempts(self):
        store, first_id, first_marker = self.pending_marker()
        retry_context = self.context({"outcome": "unknown"}, ci_retry_unresolved=True)
        second = self.request(retry_context, attempt=2)
        second_id = request_id(self.receipt["publication_id"], SHA, ["ci"], 2)
        self.assertEqual(store.dispatched(second_id)["retry_after_unresolved"], [[first_id, 1]])
        third_context = self.context(runs(run_id="retry-run"), ci_retry_unresolved=True)
        third = self.request(third_context, attempt=3)
        third_id = request_id(self.receipt["publication_id"], SHA, ["ci"], 3)
        self.assertEqual(store.dispatched(third_id)["retry_after_unresolved"],
                         [[first_id, 1], [second_id, 2]])

        self.assertEqual(second["outcomes"][0]["outcome"], "unknown")
        self.assertEqual(second["retry_after_unresolved"], [{
            "request_id": second_id, "workflow": "ci", "attempt": 2,
            "prior_attempts": [{"request_id": first_id, "attempt": 1}],
        }])
        self.assertEqual(third["request_id"], third_id)
        self.assertEqual(third["outcomes"][0]["outcome"], "run")
        self.assertEqual(third["retry_after_unresolved"], [{
            "request_id": third_id, "workflow": "ci", "attempt": 3,
            "prior_attempts": [{"request_id": first_id, "attempt": 1},
                               {"request_id": second_id, "attempt": 2}],
        }])
        self.assertEqual(store.dispatched(first_id), first_marker)
        self.assertIsNone(store.outcome(first_id))
        self.assertIsNone(store.outcome(second_id))
        self.assertEqual(store.outcome(third_id)["runs"][0]["run_id"], "retry-run")

        # Runs discovered later resolve their own attempts, not the retry.
        first_late = self.request(self.context(runs(run_id="late-first-run"),
                                               ci_retry_unresolved=True), attempt=1)
        second_late = self.request(self.context(runs(run_id="late-second-run"),
                                                ci_retry_unresolved=True), attempt=2)
        self.assertTrue(first_late["replayed"])
        self.assertTrue(second_late["replayed"])
        self.assertEqual(second_late["retry_after_unresolved"][0]["prior_attempts"], [
            {"request_id": first_id, "attempt": 1}])
        self.assertEqual(store.outcome(first_id)["runs"][0]["run_id"], "late-first-run")
        self.assertEqual(store.outcome(second_id)["runs"][0]["run_id"], "late-second-run")
        self.assertEqual(store.outcome(third_id)["runs"][0]["run_id"], "retry-run")
        batches = store.exact_batches(self.receipt["publication_id"], SHA)
        self.assertEqual({row["request_id"] for row in batches},
                         {first_id, second_id, third_id})
        with patch("mizu.kernel.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "no known run"):
                self.request(self.context({}, ci_retry_unresolved=True), attempt=4)
            invoke.assert_not_called()

    def test_retry_risk_retains_each_unresolved_member_at_a_prior_attempt(self):
        store, first_id, _ = self.pending_marker()
        publication = self.receipt["publication_id"]
        batch = request_id(publication, SHA, ["ci", "lint"])
        grouped_id = member_id(request_id(publication, SHA, ["ci"]), batch)
        grouped = {**ci_binding(grouped_id, publication), "sha": SHA, "workflows": ["ci"],
                   "attempt": 1, "covered": [], "dispatched_at": "2026-10-20T00:00:00+00:00",
                   "batch_id": batch, "batch_workflows": ["ci", "lint"]}
        store.mark_dispatch(grouped_id, grouped)
        retried = self.request(self.context({"outcome": "unknown"}, ci_retry_unresolved=True),
                               attempt=2)
        second_id = request_id(publication, SHA, ["ci"], 2)
        expected = [{"request_id": identity, "attempt": 1}
                    for identity in sorted((first_id, grouped_id))]
        self.assertEqual(store.dispatched(second_id)["retry_after_unresolved"],
                         [[row["request_id"], 1] for row in expected])
        self.assertEqual(retried["retry_after_unresolved"][0]["prior_attempts"], expected)

    def test_pending_retry_recovery_preserves_its_original_policy_decision(self):
        store, first_id, first_marker = self.pending_marker()
        initial = self.context(runs(run_id="retry-run"), ci_retry_unresolved=True)
        with patch.object(CiRequests, "_reserve_commit_locked", side_effect=Denied("interrupted")):
            with self.assertRaisesRegex(Denied, "interrupted"):
                self.request(initial, attempt=2)
        second_id = request_id(self.receipt["publication_id"], SHA, ["ci"], 2)
        self.assertEqual(store.pending_batch(self.receipt["publication_id"]), second_id)
        reserved_retry = store._reserve_read(self.receipt["publication_id"])[0]["markers"][0]
        self.assertEqual(reserved_retry["retry_after_unresolved"], [[first_id, 1]])

        # The earlier run arrives after the retry intent despite its skewed timestamp.
        first_outcome = {key: value for key, value in first_marker.items()
                         if key != "dispatched_at"}
        first_outcome.update(requested_at="2000-01-01T00:00:00+00:00",
                             runs=runs(run_id="late-first-run")["runs"])
        self.assertLess(dt.datetime.fromisoformat(first_outcome["requested_at"]),
                        dt.datetime.fromisoformat(reserved_retry["dispatched_at"]))
        store.record_outcome(first_id, first_outcome)
        recovered = self.request(self.context(runs(run_id="recovered-retry"),
                                              ci_retry_unresolved=False), attempt=2)

        self.assertEqual(recovered["outcomes"][0]["outcome"], "run")
        self.assertEqual(store.dispatched(second_id)["retry_after_unresolved"], [[first_id, 1]])
        self.assertEqual(recovered["retry_after_unresolved"][0]["prior_attempts"], [
            {"request_id": first_id, "attempt": 1}])
        self.assertEqual(store.outcome(first_id)["runs"][0]["run_id"], "late-first-run")
        self.assertEqual(store.outcome(second_id)["runs"][0]["run_id"], "recovered-retry")
        self.assertIsNone(store.pending_batch(self.receipt["publication_id"]))

    def test_retry_risk_is_fixed_before_concurrent_reconciliation(self):
        store, first_id, first_marker = self.pending_marker()
        first_outcome = {key: value for key, value in first_marker.items()
                         if key != "dispatched_at"}
        first_outcome.update(requested_at="2000-01-01T00:00:00+00:00",
                             runs=runs(run_id="late-first-run")["runs"])
        original_risk = CiRequests._with_retry_risk
        original_record = CiRequests.record_outcome
        writer_started, writer_done = threading.Event(), threading.Event()
        threads, failures = [], []

        def record_outcome(ledger, identity, record):
            writer_started.set()
            try:
                return original_record(ledger, identity, record)
            finally:
                writer_done.set()

        def write_prior():
            try:
                store.record_outcome(first_id, first_outcome)
            except BaseException as exc:
                failures.append(exc)

        def reserve_then_race(ledger, markers, retry_risk):
            reserved = original_risk(markers, retry_risk)
            thread = threading.Thread(target=write_prior, daemon=True)
            threads.append(thread)
            thread.start()
            if not writer_started.wait(2):
                raise AssertionError("reconciliation did not enter the ledger")
            if writer_done.is_set():
                raise AssertionError("reconciliation crossed the reservation lock")
            return reserved

        with patch.object(CiRequests, "record_outcome", record_outcome), \
                patch.object(CiRequests, "_with_retry_risk", reserve_then_race):
            retried = self.request(self.context({"outcome": "unknown"},
                                                ci_retry_unresolved=True), attempt=2)
        threads[0].join(5)
        self.assertFalse(threads[0].is_alive())
        self.assertTrue(writer_done.is_set())
        self.assertEqual(failures, [])
        second_id = request_id(self.receipt["publication_id"], SHA, ["ci"], 2)
        self.assertEqual(store.dispatched(second_id)["retry_after_unresolved"], [[first_id, 1]])
        self.assertEqual(retried["retry_after_unresolved"][0]["prior_attempts"], [
            {"request_id": first_id, "attempt": 1}])
        self.assertEqual(store.outcome(first_id)["runs"][0]["run_id"], "late-first-run")

    def test_exact_batches_use_the_bounded_proof_not_the_display_count(self):
        for attempt in range(1, 10):
            store, identity, marker = self.pending_marker(attempt=attempt)
            record = {key: value for key, value in marker.items() if key != "dispatched_at"}
            record.update(outcome="not_dispatched", reason_code="provider_rejected", runs=[],
                          requested_at="2026-10-20T00:01:00+00:00")
            store.record_outcome(identity, record)
        store, pending_id, _ = self.pending_marker(attempt=10)

        batches = store.exact_batches(self.receipt["publication_id"], SHA)
        self.assertIsNotNone(batches)
        self.assertEqual(len(batches), 10)
        self.assertEqual(next(row for row in batches if row["request_id"] == pending_id)["state"],
                         "unresolved")

    def test_adapter_validates_each_exact_outcome_for_dispatch_and_reconciliation(self):
        publication = self.receipt["publication_id"]
        calls = [{"workflow": w, "request_id": request_id(publication, SHA, [w], 2), "attempt": 2}
                 for w in ("ci", "lint")]
        refused = {**calls[0], "outcome": "not_dispatched", "reason_code": "provider_rejected"}
        run = {**calls[1], "outcome": "run", "run": runs(workflow="lint")["runs"][0]}
        envelope = {"publication_id": publication, "sha": SHA}
        for method, op in ((ci_dispatch.request_runs_via, "request_runs"),
                           (ci_dispatch.reconcile_runs_via, "reconcile_runs")):
            settings = adapter_settings({})
            with patch("mizu_development.vcs.invoke", return_value={**envelope, "outcomes": [run, refused]}) as invoke:
                result = ci_call(method, settings, publication, SHA, calls)
            with patch("mizu_development.vcs.invoke") as adapter, self.assertRaises(Denied):
                ci_call(method, settings, publication, SHA,
                        [calls[0], {**calls[1], "request_id": calls[0]["request_id"]}])
            adapter.assert_not_called()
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
                with self.subTest(op=op, response=bad), patch("mizu_development.vcs.invoke", return_value=bad):
                    with self.assertRaises(Denied):
                        ci_call(method, settings, publication, SHA, calls)

    def test_adapter_refuses_more_than_eight_workflows_before_invocation(self):
        publication = self.receipt["publication_id"]
        calls = [{"workflow": w, "request_id": request_id(publication, SHA, [w]), "attempt": 1}
                 for w in map(str, range(9))]
        settings = adapter_settings({})
        with patch("mizu_development.vcs.invoke") as invoke, self.assertRaises(Denied):
            ci_call(ci_dispatch.request_runs_via, settings, publication, SHA, calls)
        invoke.assert_not_called()

    def test_typed_ci_diagnostic_is_bounded_configurable_and_untrusted(self):
        publication = self.receipt["publication_id"]
        call = {"workflow": "ci", "request_id": request_id(publication, SHA, ["ci"]), "attempt": 1}
        response = {"publication_id": publication, "sha": SHA, "outcomes": [
            {**call, "outcome": "not_dispatched", "reason_code": "provider_rejected",
             "diagnostic": "abcdefgh"}]}
        with patch("mizu_development.vcs.invoke", return_value=response):
            result, = ci_call(ci_dispatch.request_runs_via,
                             adapter_settings({}, diagnostic_bytes=4), publication, SHA, [call])
            hidden, = ci_call(ci_dispatch.request_runs_via,
                             adapter_settings({}, diagnostic_bytes=0), publication, SHA, [call])
        self.assertEqual(result["diagnostic"],
                         "\nAdapter diagnostic (external-untrusted; CI driver; tail capped at 4 bytes):\nefgh")
        self.assertNotIn("diagnostic", hidden)
        response["outcomes"][0]["diagnostic"] = ["bad"]
        with patch("mizu_development.vcs.invoke", return_value=response), self.assertRaisesRegex(Denied, "diagnostic"):
            ci_call(ci_dispatch.request_runs_via, adapter_settings({}, diagnostic_bytes=8),
                    publication, SHA, [call])

    def test_maximum_control_diagnostic_roundtrips_with_worst_case_escaping(self):
        store, identity, marker = self.pending_marker()
        record = {key: value for key, value in marker.items() if key != "dispatched_at"}
        diagnostic = adapter_text_diagnostic("\x01" * 8192, source="VCS", maximum_bytes=8192)
        record.update(outcome="not_dispatched", reason_code="pre_dispatch_refusal", runs=[],
                      requested_at="2026-10-21T00:00:00+00:00", diagnostic=diagnostic)
        store.record_outcome(identity, record)
        stored = store.outcome(identity)
        self.assertEqual(stored["diagnostic"], diagnostic)
        self.assertLessEqual(store._path(identity, "request").stat().st_size,
                             CI_DIAGNOSTIC_RECORD_BYTES)

    def test_terminal_no_dispatch_is_durable_and_replays_without_a_provider_call(self):
        from mizu_development.ci_conclusions import read_pending

        for diagnostic in (False, True):
            with self.subTest(diagnostic=diagnostic):
                self.setUp()
                identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
                payload = {"outcome": "not_dispatched", "request_id": identity, "attempt": 1,
                           "reason_code": "provider_rejected" if diagnostic else "pre_dispatch_refusal"}
                if diagnostic:
                    payload["diagnostic"] = "abcdefgh"
                    ctx = self.context(payload, diagnostic_bytes=4)
                    expected = ("\nAdapter diagnostic (external-untrusted; CI driver; "
                                "tail capped at 4 bytes):\nefgh")
                else:
                    ctx = self.context(payload)
                first = self.request(ctx)
                stored = CiRequests(self.project.root).outcome(identity)
                if diagnostic:
                    self.assertEqual(first["diagnostic"], expected)
                    self.assertEqual(stored["diagnostic"], expected)
                else:
                    self.assertEqual(first["outcome"], "not_dispatched")
                    self.assertEqual(first["reason_code"], "pre_dispatch_refusal")
                    self.assertEqual(first["runs"], [])
                    self.assertEqual(read_pending(self.project, "worker"), [])
                    # The refusal names the branch's recorded head, so a retry needs no
                    # extra status read.
                    self.assertEqual(first["latest_publication"]["publication_id"],
                                     self.receipt["publication_id"])
                    self.assertEqual(first["latest_publication"]["published_sha"], SHA)
                    self.assertEqual(stored["outcome"], "not_dispatched")
                    row = CiRequests(self.project.root).daily()["days"][0]["items"][0]
                    self.assertEqual((row["state"], row["attempt"], row["reason_code"]),
                                     ("not_dispatched", 1, "pre_dispatch_refusal"))
                    activity = ctx.run_evidence()["ci_requests"]["requests"][0]
                    self.assertEqual((activity["state"], activity["attempt"], activity["reason_code"]),
                                     ("not_dispatched", 1, "pre_dispatch_refusal"))
                with patch("mizu_development.ci_dispatch.request_runs_via",
                           side_effect=AssertionError("terminal replay cannot call the adapter")):
                    again = self.request(self.context(runs()))
                self.assertTrue(again["replayed"])
                self.assertEqual(again["request_id"], identity)
                self.assertEqual(read_pending(self.project, "worker"), [])
                if diagnostic:
                    self.assertEqual(again["diagnostic"], expected)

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

    def test_replay_rejects_outcome_not_bound_by_its_dispatch_marker(self):
        for case in ("stored run sha", "unbound coverage"):
            with self.subTest(case=case):
                self.setUp()
                if case == "unbound coverage":
                    ctx = self.context(runs(), poll_enabled=True)
                    recorded = self.covered_item("recorded")
                    other = self.covered_item("other")
                    self.request_covered(ctx, [recorded])
                else:
                    self.request(self.context(runs()))
                identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
                store = CiRequests(self.project.root)
                path = store.root / f"{identity}.request.json"
                record = read_json(path)
                if case == "stored run sha":
                    record["runs"][0]["head_sha"] = OTHER_SHA
                else:
                    record["covered"][0]["id"] = other["id"]
                path.write_text(json.dumps(record), encoding="utf-8")

                if case == "stored run sha":
                    with self.assertRaises(Denied):
                        store.outcome(identity)
                with patch("mizu_development.ci_dispatch.request_runs_via",
                           side_effect=AssertionError("an existing dispatch must not be retried")):
                    with self.assertRaises(Denied):
                        if case == "unbound coverage":
                            self.request_covered(self.context(runs(), poll_enabled=True), [other])
                        else:
                            self.request(self.context(runs()))
                if case == "unbound coverage":
                    self.assertEqual(self.project.work_items.get(other["id"])["status"], "open")
                self.assert_daily_unresolved(store, identity)

    def test_an_unresolved_dispatch_is_never_retried_blindly(self):
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        dispatch = CiRequests(self.project.root)._path(identity, "dispatch")
        write_json(dispatch, {
            "request_id": identity, "sha": SHA, "workflows": ["ci"], "attempt": 1, "covered": []})
        recorded = dispatch.read_bytes()
        ctx = self.context(runs())
        with self.assertRaises(Denied):
            self.request(ctx)
        with self.assertRaises(Denied):
            CiRequests(self.project.root).outcome(identity)
        self.assertEqual(dispatch.read_bytes(), recorded)
        self.assertEqual(self.request_records(), [dispatch])

    def test_host_only_driver_grant_is_required(self):
        ctx = self.context(runs())
        driver = ctx.config.drivers["ci_dispatch"]
        for replacement in (None, dataclasses.replace(driver, roles=("worker",)),
                            dataclasses.replace(driver, observation_queue=None)):
            with self.subTest(driver=replacement), patch.dict(ctx.config.drivers, ci_dispatch=replacement):
                self.assert_request_refused(ctx)

    def test_an_unpublished_target_is_refused(self):
        ctx = self.context(runs())
        self.assert_request_refused(ctx, {"publication_id": "0" * 64, "workflows": ["ci"]})

    def test_missing_workflow_stays_unknown_and_only_it_is_reconciled(self):
        store = CiRequests(self.project.root)
        first = self.request(self.context(runs()), workflows=("ci", "lint"))
        self.assertEqual([r["outcome"] for r in first["outcomes"]], ["run", "unknown"])
        observed = self.project.kernel_queues.read("ci_dispatch_observations", "role:worker")
        self.assertEqual([row["body"]["outcome"] for row in observed["messages"]],
                         ["run", "unknown"])
        unknown = first["outcomes"][1]
        self.assertIsNone(store.outcome(unknown["request_id"]))
        self.assertIsNotNone(store.dispatched(unknown["request_id"]))
        # Validate every requested sibling before reconciling the missing one.
        path = store._path(first["outcomes"][0]["request_id"], "request")
        outcome = read_json(path)
        write_json(path, dict(outcome, unexpected=True))
        with patch("mizu.kernel.invoke") as invoke:
            with self.assertRaisesRegex(Denied, "unbound CI request outcome"):
                self.request(self.context({}), workflows=("ci", "lint"))
            write_json(path, outcome)
            with self.assertRaisesRegex(Denied, "preceding"):
                self.request(self.context({}), workflows=("lint",), attempt=2)
            with self.assertRaisesRegex(Denied, "separately"):
                self.request(self.context({}), workflows=("lint", "new"))
        invoke.assert_not_called()
        with patch("mizu.kernel.invoke", wraps=kernel_invoke) as invoke:
            replay = self.request(self.context(runs(workflow="lint")), workflows=("lint", "ci"))
        self.assertTrue(replay["replayed"])
        self.assertEqual(invoke.call_args.args[1]["op"], "reconcile_runs")
        self.assertEqual(invoke.call_args.args[1]["workflows"], [
            {key: unknown[key] for key in ("request_id", "attempt", "workflow")}])
        self.assertEqual([r["outcome"] for r in replay["outcomes"]], ["run", "run"])
        self.assertEqual(replay["request_id"], first["request_id"])
        with patch("mizu.kernel.invoke") as invoke:
            self.assertEqual(self.request(self.context({}), workflows=("ci", "lint")), replay)
        invoke.assert_not_called()

    def test_multi_workflow_reservation_recovers_after_partial_failure(self):
        # A write failure after the first singleton marker leaves a complete
        # intent; exact replay repairs it, while no adapter call occurs before
        # the reservation is complete.
        publication = self.receipt["publication_id"]
        store = CiRequests(self.project.root)
        workflows = ["ci", "lint"]

        def singleton(workflow):
            batch = request_id(publication, SHA, workflows)
            return ci_requests.member_id(request_id(publication, SHA, [workflow]), batch)

        ci_run = {"workflow": "ci", "run_id": "run-ci",
                  "head_sha": SHA, "url": "https://ci.invalid/1"}
        lint_run = {"workflow": "lint", "run_id": "run-lint",
                    "head_sha": SHA, "url": "https://ci.invalid/2"}
        import mizu_development.ci_requests as ci_module
        original = ci_module.write_json
        seen = []

        def faulty(path, value, *, exclusive=False):
            if exclusive and str(path).endswith(".dispatch.json"):
                seen.append(Path(path).name)
                if len(seen) == 2:
                    raise OSError("injected dispatch failure")
            return original(path, value, exclusive=exclusive)

        with patch("mizu_development.ci_requests.write_json", side_effect=faulty), \
                patch("mizu_development.vcs.run") as adapter:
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
        self.assertEqual({identity for identity, _ in store.require_proof(publication)},
                         {ci_id, lint_id})
        # An interrupted reservation cannot replace a lost proof on replay.
        proof = store._seek_path(publication)
        saved = proof.read_bytes()
        proof.unlink()
        with patch("mizu_development.vcs.run", side_effect=AssertionError("adapter called")):
            with self.assertRaisesRegex(Denied, "Missing CI request seek proof"):
                self.request(self.context({}), workflows=workflows)
        self.assertEqual(read_json(journal_path), journal)
        self.assertFalse(proof.exists())
        proof.write_bytes(saved)
        # Recovery would spend; only committed replay is read-only.
        tight = self.context({})
        tight.config = dataclasses.replace(tight.config, ci_requests=EvidenceBounds(record_limit=1))
        with patch("mizu_development.vcs.run", side_effect=AssertionError("adapter called")):
            with self.assertRaisesRegex(Denied, "record limit"):
                self.request(tight, workflows)
        self.assertEqual(read_json(journal_path), journal)
        # The exact batch repairs the marker and dispatches after commit.
        result = self.request(self.context({"runs": [ci_run, lint_run]}),
                              workflows=workflows)
        self.assertEqual({run["workflow"]: run for run in result["runs"]},
                         {"ci": ci_run, "lint": lint_run})
        self.assertFalse(journal_path.exists())
        with patch("mizu_development.vcs.run", side_effect=AssertionError("adapter called")):
            replay = self.request(tight, workflows)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["runs"], result["runs"])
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
        identities = [ci_requests.member_id(request_id(publication, SHA, [workflow]), batch)
                      for workflow in workflows]

        pid = os.fork()
        if pid == 0:
            try:
                import mizu_development.ci_requests as ci_module
                original = ci_module.write_json

                def crash_after_intent(path, value, *, exclusive=False):
                    result = original(path, value, exclusive=exclusive)
                    if str(path).endswith(".reserve.json"):
                        os._exit(91)
                    return result

                with patch("mizu_development.ci_requests.write_json", side_effect=crash_after_intent):
                    with patch("mizu_development.vcs.run",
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

        with patch("mizu_development.vcs.run") as adapter:
            with self.assertRaisesRegex(Denied, "reservation is still pending"):
                self.request(self.context({"runs": [ci_run]}), workflows=("ci",))
        adapter.assert_not_called()

        result = self.request(self.context({"runs": [ci_run, lint_run]}),
                              workflows=workflows)
        self.assertEqual({run["workflow"]: run for run in result["runs"]},
                         {"ci": ci_run, "lint": lint_run})
        self.assertFalse(journal_path.exists())

    def test_crash_recovery_on_exact_replay_depends_on_crash_point(self):
        # A crash before the adapter answers leaves a durable recovery point.
        # Exact replay either completes and dispatches once (uncommitted
        # journal) or only reconciles (committed), depending on where it died.
        if not hasattr(os, "fork"):
            self.skipTest("requires fork for os._exit crash simulation")
        for case in ("between writes", "before commit", "after commit"):
            with self.subTest(case=case):
                self.setUp()
                publication = self.receipt["publication_id"]
                store = CiRequests(self.project.root)
                workflows = ["ci", "lint"]
                ci_run = {"workflow": "ci", "run_id": "run-ci",
                          "head_sha": SHA, "url": "https://ci.invalid/1"}
                lint_run = {"workflow": "lint", "run_id": "run-lint",
                            "head_sha": SHA, "url": "https://ci.invalid/2"}
                batch = request_id(publication, SHA, sorted(workflows), 1)
                ci_id = ci_requests.member_id(request_id(publication, SHA, ["ci"]), batch)
                lint_id = ci_requests.member_id(request_id(publication, SHA, ["lint"]), batch)

                pid = os.fork()
                if pid == 0:
                    try:
                        if case == "between writes":
                            import mizu_development.ci_requests as ci_module
                            original = ci_module.write_json
                            seen = []

                            def faulty(path, value, *, exclusive=False):
                                if exclusive and str(path).endswith(".dispatch.json"):
                                    seen.append(Path(path).name)
                                    if len(seen) == 2:
                                        os._exit(91)
                                return original(path, value, exclusive=exclusive)

                            with patch("mizu_development.ci_requests.write_json", side_effect=faulty), \
                                    patch("mizu_development.vcs.run",
                                          side_effect=lambda *args, **kwargs: os._exit(99)):
                                self.request(self.context({"runs": [ci_run, lint_run]}),
                                             workflows=workflows)
                        elif case == "before commit":
                            with patch.object(CiRequests, "_reserve_commit_locked",
                                              side_effect=lambda *args, **kwargs: os._exit(91)), \
                                    patch("mizu_development.vcs.run",
                                          side_effect=lambda *args, **kwargs: os._exit(99)):
                                self.request(self.context({"runs": [ci_run, lint_run]}),
                                             workflows=workflows)
                        else:
                            with patch("mizu.kernel.drivers.run",
                                       side_effect=lambda *args, **kwargs: os._exit(91)):
                                self.request(self.context({"runs": [ci_run, lint_run]}),
                                             workflows=workflows)
                    except Exception:
                        os._exit(98)
                    os._exit(0)
                _, status = os.waitpid(pid, 0)
                self.assertEqual(os.waitstatus_to_exitcode(status), 91)
                journal_path = store._reserve_path(publication)
                expected_runs = {"ci": ci_run, "lint": lint_run}
                if case == "between writes":
                    # Adapter never reached: ci exists, lint absent, no outcomes.
                    self.assertTrue(store._path(ci_id, "dispatch").exists())
                    self.assertFalse(store._path(lint_id, "dispatch").exists())
                    self.assertIsNotNone(store.dispatched(ci_id))
                    self.assertIsNone(store.dispatched(lint_id))
                    self.assertIsNone(store.outcome(ci_id))
                    self.assertIsNone(store.outcome(lint_id))
                    self.assertTrue(journal_path.exists())
                    journal = read_json(journal_path)
                    self.assertEqual(journal["batch"], batch)
                    self.assertEqual({m["request_id"] for m in journal["markers"]},
                                     {ci_id, lint_id})
                    # The second index entry dangles without its marker yet.
                    self.assertEqual({identity for identity, _ in store.require_proof(publication)},
                                     {ci_id, lint_id})
                    # Neither a partial replay nor an orphan outcome on the missing
                    # sibling can invoke the provider or consume the reservation.
                    with patch("mizu_development.vcs.run") as adapter:
                        with self.assertRaisesRegex(Denied, "pending"):
                            self.request(self.context({}), workflows=("ci",))
                        orphan = store._path(lint_id, "request")
                        write_json(orphan, {})
                        with self.assertRaisesRegex(Denied, "unbound CI request outcome"):
                            self.request(self.context({}), workflows=workflows)
                        orphan.unlink()
                    adapter.assert_not_called()
                    self.assertEqual(read_json(journal_path), journal)
                    # Exact replay recovers the same set and dispatches once.
                    result = self.request(self.context({"runs": [ci_run, lint_run]}),
                                          workflows=workflows)
                    self.assertFalse(result["replayed"])
                    self.assertEqual({run["workflow"]: run for run in result["runs"]},
                                     expected_runs)
                    self.assertTrue(store._path(lint_id, "dispatch").exists())
                    self.assertFalse(journal_path.exists())
                    for workflow, run in (("ci", ci_run), ("lint", lint_run)):
                        identity = ci_requests.member_id(request_id(publication, SHA, [workflow]), batch)
                        self.assertEqual(store.outcome(identity)["runs"], [run])
                    # A further exact replay only observes; it never dispatches again.
                    with patch("mizu.kernel.invoke") as invoke:
                        replay = self.request(self.context({"runs": [ci_run, lint_run]}),
                                              workflows=workflows)
                    invoke.assert_not_called()
                    self.assertTrue(replay["replayed"])
                    self.assertEqual(replay["runs"], result["runs"])
                elif case == "before commit":
                    self.assertEqual(read_json(journal_path)["batch"], batch)
                    identities = [ci_requests.member_id(
                        request_id(publication, SHA, [workflow]), batch) for workflow in workflows]
                    self.assertTrue(all(store._path(identity, "dispatch").exists()
                                        for identity in identities))
                    self.assertTrue(all(store.outcome(identity) is None for identity in identities))
                    ctx = self.context({"runs": [ci_run, lint_run]})
                    with patch.object(ci_dispatch, "request_runs_via",
                                      wraps=ci_dispatch.request_runs_via) as dispatch, \
                            patch.object(ci_dispatch, "reconcile_runs_via",
                                         wraps=ci_dispatch.reconcile_runs_via) as reconcile:
                        result = self.request(ctx, workflows=workflows)
                    self.assertEqual(dispatch.call_count, 1)
                    reconcile.assert_not_called()
                    self.assertFalse(result["replayed"])
                    self.assertEqual({run["workflow"]: run for run in result["runs"]},
                                     expected_runs)
                    self.assertFalse(journal_path.exists())
                else:
                    # Reservation crossed its point of no return, but the adapter
                    # never answered: complete markers and no outcomes.
                    self.assertTrue(store._path(ci_id, "dispatch").exists())
                    self.assertTrue(store._path(lint_id, "dispatch").exists())
                    self.assertIsNone(store.outcome(ci_id))
                    self.assertIsNone(store.outcome(lint_id))
                    self.assertFalse(journal_path.exists())
                    self.assertEqual({identity for identity, _ in store.require_proof(publication)},
                                     {ci_id, lint_id})
                    # Exact replay must reconcile without a new dispatch.
                    with patch("mizu_development.ci_dispatch.request_runs_via") as dispatch:
                        dispatch.side_effect = AssertionError("must not redispatch after commit")
                        result = self.request(self.context({"runs": [ci_run, lint_run]}),
                                              workflows=workflows)
                    self.assertTrue(result["replayed"])
                    self.assertEqual({run["workflow"]: run for run in result["runs"]},
                                     expected_runs)
                    # A further replay observes the stored outcomes with no adapter call.
                    with patch("mizu.kernel.invoke") as invoke:
                        replay = self.request(self.context({"runs": [ci_run, lint_run]}),
                                              workflows=workflows)
                    invoke.assert_not_called()
                    self.assertTrue(replay["replayed"])

    @staticmethod
    def group_markers(publication, batch, ci_id, lint_id):
        return [{**ci_binding(identity, publication), "sha": SHA, "workflows": [name],
                 "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": [],
                 "batch_id": batch, "batch_workflows": ["ci", "lint"]}
                for name, identity in (("ci", ci_id), ("lint", lint_id))]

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
        ci_id = ci_requests.member_id(request_id(publication, SHA, ["ci"]), batch)
        lint_id = ci_requests.member_id(request_id(publication, SHA, ["lint"]), batch)
        marker_ci, marker_lint = self.group_markers(publication, batch, ci_id, lint_id)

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
            with self.assertRaises(Denied):
                store.pending_batch(publication)
            with self.assertRaises(Denied):
                store.recover_uncommitted(batch, template)
            with patch("mizu_development.vcs.run") as adapter:
                with self.assertRaises(Denied):
                    self.request(self.context({"runs": [ci_run, lint_run]}),
                                 workflows=workflows)
            adapter.assert_not_called()
        # An ambiguous journal (wrong batch binding, mismatched set) also refuses.
        journal_path.write_bytes(good)
        journal = read_json(journal_path)
        damaged = [{k: v for k, v in marker_lint.items() if k != field}
                   for field in ("attempt", "covered", "batch_id", "batch_workflows")]
        for marker in damaged:
            self.assertIsNone(_unresolved_summary(marker, lint_id))
        # Records carrying the old provider fields are unknown fields, not a
        # binding that can override the live member identity.
        old_form = dict(marker_lint, provider_publication_id=publication,
                        provider_request_id=batch)
        self.assertIsNone(_unresolved_summary(old_form, lint_id))
        for invalid in [*damaged, old_form]:
            write_json(journal_path, {**journal, "markers": [marker_ci, invalid]})
            with patch("mizu.kernel.invoke") as adapter:
                with self.assertRaisesRegex(Denied, "reservation journal"):
                    self.request(self.context({}), workflows=workflows)
                adapter.assert_not_called()
        bad_markers = [dict(marker_lint, request_id=ci_id)]
        journal_path.write_bytes(canonical({**journal, "markers": bad_markers}))
        with patch("mizu_development.vcs.run") as adapter:
            with self.assertRaises(Denied):
                store.recover_uncommitted(batch, template)
            with self.assertRaises(Denied):
                self.request(self.context({"runs": [ci_run, lint_run]}),
                             workflows=workflows)
        adapter.assert_not_called()
        # A mismatched template (different covered set) refuses as well.
        journal_path.write_bytes(good)
        covered = [{"id": "wi_x", "rev": 1, "kind": "ci", "publication_id": publication,
                    "branch": "main", "sha": SHA, "checks": ["unit"]}]
        other = [dict(marker, covered=covered) for marker in template]
        with self.assertRaises(Denied):
            store.recover_uncommitted(batch, other)
        # A seek entry without its marker becomes valid when the uncommitted
        # journal completes it; restored evidence still recovers.
        self.assertEqual(len(store.require_proof(publication)), 2)
        self.assertFalse(store._path(lint_id, "dispatch").exists())
        recovered = store.recover_uncommitted(batch, template)
        self.assertEqual({m["request_id"] for m in recovered}, {ci_id, lint_id})
        self.assertTrue(store._path(lint_id, "dispatch").exists())
        self.assertFalse(journal_path.exists())
        self.assertFalse(store.daily()["scan_stopped"])

    def test_damaged_workflow_evidence_authorizes_neither_retry_nor_redispatch(self):
        publication = self.receipt["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        payload = {"outcome": "not_dispatched", "request_id": identity, "attempt": 1,
                   "reason_code": "provider_rejected"}
        self.request(self.context(payload))
        store = CiRequests(self.project.root)
        record = store._path(identity, "request")
        proof = read_json(record)
        for changes in ({"sha": OTHER_SHA}, {"attempt": True}, {"covered": None}, {"unexpected": True}):
            write_json(record, {**proof, **changes})
            with self.subTest(changes=changes), patch("mizu_development.ci_dispatch.request_runs_via") as dispatch:
                with self.assertRaisesRegex(Denied, "preceding"):
                    self.request(self.context({}), attempt=2)
                dispatch.assert_not_called()
        self.assertIsNone(store.dispatched(request_id(publication, SHA, ["ci"], 2)))
        # The seek entry still witnesses a dispatch even if both files vanish.
        record.unlink()
        store._path(identity, "dispatch").unlink()
        with patch("mizu_development.vcs.run") as adapter:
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

    def assert_daily_unresolved(self, store, identity):
        listing = store.daily()
        self.assertEqual(listing["total"], 1)
        item = listing["days"][0]["items"][0]
        self.assertEqual(item["request_id"], identity)
        self.assertEqual(item["state"], "unresolved")
        self.assertEqual(item["runs"], [])

    def assert_request_refused(self, ctx, args=None):
        with self.assertRaises(Denied):
            if args is None:
                self.request(ctx)
            else:
                ctx.handle("vcs_request", args)
        self.assertEqual(self.request_records(), [])

    def test_a_covered_item_waits_for_the_requested_checks(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        role = ctx.role
        ctx.role = dataclasses.replace(role, allowed_wait_kinds=("code_change",))
        with self.assertRaises(Denied):
            self.request_covered(ctx, [covered])
        self.assertEqual(self.request_records(), [])
        ctx.role = role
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

    def test_unresolved_request_wait_can_be_rebound_to_a_policy_retry(self):
        covered = self.covered_item(checks=("lint",))
        first_context = self.context(runs(workflow="ci", run_id="first-run"), poll_enabled=True)
        first = first_context.handle("vcs_request", {
            "publication_id": self.receipt["publication_id"],
            "workflows": ["ci", "lint"], "covered": [covered]})
        self.assertEqual(first["outcomes"][1]["outcome"], "unknown")
        item = self.project.work_items.get(covered["id"])
        self.assertEqual(item["status"], "blocked")
        self.assertEqual(item["wait"]["request_id"], first["request_id"])

        # A holder explicitly renews the blocked wait before changing request ID.
        opened = self.project.work_items.transition(
            item["id"], expected_rev=item["rev"], status="open", actor="worker",
            reason="The first request remained unresolved; retrying under deployment policy")
        doing = self.project.work_items.transition(
            item["id"], expected_rev=opened["rev"], status="doing", actor="worker")
        retry_context = self.context(runs(workflow="lint", run_id="retry-lint"),
                                     poll_enabled=True, ci_retry_unresolved=True)
        retried = retry_context.handle("vcs_request", {
            "publication_id": self.receipt["publication_id"], "workflows": ["lint"],
            "attempt": 2,
            "covered": [{"id": covered["id"], "rev": doing["rev"], "checks": ["lint"]}]})

        retry_id = request_id(self.receipt["publication_id"], SHA, ["lint"], 2)
        self.assertEqual(retried["outcomes"][0]["outcome"], "run")
        self.assertEqual(retried["retry_after_unresolved"][0]["prior_attempts"], [
            {"request_id": first["outcomes"][1]["request_id"], "attempt": 1}])
        item = self.project.work_items.get(covered["id"])
        self.assertEqual(item["status"], "blocked")
        self.assertEqual(item["wait"]["request_id"], retry_id)
        self.assertEqual(item["wait"]["checks"], ["lint"])

    def test_coverage_limits_precede_dispatch(self):
        ctx = self.context(runs(), poll_enabled=True)
        item = self.covered_item()
        bulky = [{"id": "wi_%032d" % i, "rev": 1, "checks": ["x" * 100]} for i in range(16)]
        for entries, message in (({}, "array"), ([item] * 17, "Too many"), ([item, item], "Duplicate"),
                                 (bulky, "2048 UTF-8 bytes")):
            with self.subTest(message=message), self.assertRaisesRegex(Denied, message):
                self.request_covered(ctx, entries)
        self.assertEqual(self.request_records(), [])
        # Small caller decisions can still exceed the durable marker budget.
        pinned = [dict(entry, checks=["unit"], kind="ci", branch="a" * 256,
                       publication_id=self.receipt["publication_id"], sha=SHA) for entry in bulky]
        with self.assertRaisesRegex(Denied, "Receipt-bound coverage too large"):
            ci_requests.check_coverage_size(pinned)

    def test_covering_work_items_is_refused_before_a_run_is_spent(self):
        ctx = self.context(runs(), poll_enabled=True)
        store = self.project.work_items
        item = self.covered_item()
        dropped = self.covered_item("dropped")
        dropped["rev"] = store.transition(dropped["id"], expected_rev=1, status="dropped",
                                          actor="worker", reason="not needed")["rev"]
        blocked = self.covered_item("blocked")
        blocked["rev"] = store.transition(blocked["id"], expected_rev=1, status="blocked",
                                          actor="worker", wait={"kind": "code_change"})["rev"]
        for name, caller, entry in (
                ("unknown", ctx, dict(item, id="wi_" + "0" * 32)),
                ("stale", ctx, dict(item, rev=2)),
                ("dropped", ctx, dropped), ("blocked", ctx, blocked),
                ("no grant", self.context(runs(), poll_enabled=True, drop=("work_items_transition",)), item),
                ("no polling", self.context(runs()), item)):
            with self.subTest(case=name), self.assertRaises(Denied):
                self.request_covered(caller, [entry])
        self.assertEqual(self.request_records(), [])

        # The same blocked item becomes open, but only for its holder.
        project = ctx.project
        (project.workspace / "change.txt").write_text("changed")
        snapshots = project.snapshots
        snapshots.publish(snapshots.create(snapshots.capture_files(project.workspace),
                          goal="Goal", state="State", run=None, outcome="wait", summary="Changed"))
        project.prepare_queues("worker")
        opened = store.get(blocked["id"])
        self.assertEqual((opened["status"], opened["holder"]), ("open", "worker"))
        coverage = [item, dict(blocked, rev=opened["rev"])]
        other = self.context_for_request_role(ctx, "reviewer")
        other.role = dataclasses.replace(other.role, capabilities=(*other.role.capabilities, "work_items_transition"))
        with self.assertRaisesRegex(Denied, opened["id"]):
            self.request_covered(other, coverage)
        self.assertEqual(self.request_records(), [])
        result = self.request_covered(ctx, coverage)
        self.assertEqual(result["coverage"]["registered"], [item["id"], opened["id"]])

    def test_replay_keeps_coverage_and_holder_decision(self):
        for resumed in (False, True):
            with self.subTest(resumed=resumed):
                self.setUp()
                ctx = self.context(runs(), poll_enabled=True)
                covered = self.covered_item()
                first = self.request_covered(ctx, [covered])
                if resumed:
                    item = self.project.work_items.get(covered["id"])
                    # The holder takes the item back: its decision outranks the coverage.
                    self.project.work_items.transition(covered["id"], expected_rev=item["rev"],
                                                       status="doing", actor="worker")
                ctx = self.context(runs(), poll_enabled=True)
                again = self.request_covered(ctx, [covered])
                self.assertTrue(again["replayed"])
                item = self.project.work_items.get(covered["id"])
                if resumed:
                    self.assertEqual(again["runs"], first["runs"])
                    self.assertEqual(again["coverage"]["moved"], [covered["id"]])
                    self.assertEqual(item["status"], "doing")
                else:
                    self.assertEqual(item["status"], "blocked")
                    # One registration only: the replay does not wait a second time.
                    self.assertEqual(item["rev"], 2)

    def test_replay_reports_only_unrecorded_coverage_as_not_applied(self):
        for case in ("other item", "partial"):
            with self.subTest(case=case):
                self.setUp()
                ctx = self.context(runs(), poll_enabled=True)
                first = self.covered_item("first")
                second = self.covered_item("second")
                if case == "other item":
                    first_out = self.request_covered(ctx, [first])
                    ctx = self.context(runs(), poll_enabled=True)
                    again = self.request_covered(ctx, [second])
                    # The recorded run is returned; the requested coverage is reported,
                    # never silently applied to a run the record does not name.
                    self.assertTrue(again["replayed"])
                    self.assertEqual(again["runs"], first_out["runs"])
                    self.assertEqual(again["coverage"]["not_applied"], [second["id"]])
                    self.assertEqual(self.project.work_items.get(second["id"])["status"], "open")
                else:
                    self.request_covered(ctx, [first])
                    ctx = self.context(runs(), poll_enabled=True)
                    again = self.request_covered(ctx, [first, second])
                    # The recorded request covers the first item, so only the second one is
                    # not applied, and an item that is waiting is never reported as such.
                    self.assertEqual(again["coverage"]["not_applied"], [second["id"]])
                    self.assertEqual(again["coverage"]["waiting"], [first["id"]])

    def test_a_reordered_replay_is_the_same_coverage(self):
        ctx = self.context(runs(), poll_enabled=True)
        items = [self.covered_item(str(i), ["Offline checks / durable-contract"]) for i in range(16)]
        self.assertEqual(self.request_covered(ctx, items)["covered"], items)
        ctx = self.context(runs(), poll_enabled=True)
        again = self.request_covered(ctx, items[::-1])
        self.assertEqual(again["coverage"]["not_applied"], [])
        self.assertCountEqual(again["coverage"]["waiting"], [item["id"] for item in items])

    def test_the_run_record_names_the_requests_it_made(self):
        ctx = self.context(runs(), poll_enabled=True)
        covered = self.covered_item()
        out = self.request_covered(ctx, [covered])
        summary = ctx.run_evidence()["ci_requests"]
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
        self.assertEqual(ctx.run_evidence()["ci_requests"]["total"], 1)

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
                self.name_value = name
                type(self).live += 1
                type(self).created += 1
                type(self).peak = max(type(self).peak, type(self).live)

            @property
            def name(self):
                return TrackedName(self.name_value)

            def is_symlink(self):
                return False

            def is_dir(self, *, follow_symlinks=True):
                return self.name_value == ci_requests.SEEK_DIR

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
            listing = store.daily()

        self.assertEqual(listing["total"], 0)
        self.assertTrue(listing["scan_stopped"])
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
                **ci_binding(identity, publication_id),
                "sha": sha, "workflows": ["ci"], "dispatched_at": instant,
                "attempt": 1, "covered": [],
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
                **ci_binding(identity, publication), "sha": SHA,
                "workflows": ["ci"], "dispatched_at": f"{day}T00:00:00+00:00",
                "attempt": attempt, "covered": []})
        index = read_json(store._seek_path(publication))
        self.assertEqual(index["publication_id"], publication)
        self.assertEqual(index["entries"], [
            {"request_id": first, "date": "2026-10-20"},
            {"request_id": second, "date": "2026-10-21"}])
        store = CiRequests(self.project.root, EvidenceBounds(record_limit=1))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            with patch.object(store, "_seek_read", wraps=store._seek_read) as read:
                pages = store.matching_many({
                    "both": ([publication], dt.date(2026, 10, 20)),
                    "latest": ([publication], dt.datetime.fromisoformat("2026-10-20T23:30:00-01:00"))})
            read.assert_called_once_with(publication)
            self.assertEqual(pages, {"both": {"items": [second, first], "incomplete": False},
                                     "latest": {"items": [second], "incomplete": False}})

    def test_seek_matching_at_default_cap_with_older_unrelated_markers(self):
        store = CiRequests(self.project.root, EvidenceBounds())
        self.assertEqual(store.policy.record_limit, 1000)
        mkdir(store.root)
        other = "f" * 64
        for number in range(1001):
            sha = f"{number:040x}"
            identity = request_id(other, sha, ["ci"])
            write_json(store.root / f"{identity}.dispatch.json", {
                **ci_binding(identity, other), "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2020-01-01T00:00:00+00:00", "attempt": 1, "covered": []})
        publication = self.receipt["publication_id"]
        fresh = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(fresh, {
            **ci_binding(fresh, publication), "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []})
        # The shared scan really is capped in this fixture, but the seek path
        # never touches it and so never reports an incomplete page.
        self.assertTrue(store.daily()["scan_stopped"])
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([publication], dt.date(2026, 10, 1))})
        self.assertEqual(pages, {"head": {"items": [fresh], "incomplete": False}})

    def write_activity(self):
        path = self.project.root / ACTIVITY
        mkdir(path.parent)
        write_json(path, uuid.uuid4().hex)
        return path

    def fresh_receipt(self, recorded_at="2036-10-22T12:00:00+00:00"):
        with patch("mizu_development.publication.now", return_value=recorded_at):
            return Publication.record_external(
                self.project.root, branch="main", published_sha=SHA,
                code_digest="1" * 64, approval="approval", source_commit="d" * 40,
                projection=public_source_identity({}))

    def test_first_dispatch_is_found_from_its_index_without_a_scan(self):
        store = CiRequests(self.project.root, EvidenceBounds())
        self.write_activity()
        receipt = self.fresh_receipt()
        publication = receipt["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(identity, {
            **ci_binding(identity, publication), "sha": SHA,
            "workflows": ["ci"], "dispatched_at": receipt["recorded_at"],
            "attempt": 1, "covered": []})
        self.assertTrue(store._seek_path(publication).exists())
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({
                "head": ([publication], dt.datetime.fromisoformat(receipt["recorded_at"]))})
        self.assertEqual(pages, {"head": {"items": [identity], "incomplete": False}})

    def test_malformed_index_or_candidate_fails_closed(self):
        store = CiRequests(self.project.root, self.config.ci_requests)
        publication = self.receipt["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        marker = {**ci_binding(identity, publication), "sha": SHA,
                  "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []}
        store.mark_dispatch(identity, marker)
        path = store._seek_path(publication)
        good = read_json(path)
        query = {"head": ([publication], dt.date(2026, 10, 1))}
        path.write_text("{not-json", encoding="utf-8")
        self.assertTrue(store.matching_many(query)["head"]["incomplete"])
        duplicate = good["entries"] * 2
        write_json(path, {**good, "entries": duplicate, "entries_digest": digest(canonical(duplicate))})
        self.assertTrue(store.matching_many(query)["head"]["incomplete"])
        # A well-formed index whose candidate no longer agrees with its marker
        # is stale; it must not be returned as a complete absence or identity.
        write_json(path, store._seek_preflight(publication, [(identity, "2026-10-21")]))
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
        with kernel_lock(store.lock):
            store._establish_empty_locked(second)
        for publication, sha in ((first, SHA), (second, OTHER_SHA)):
            identity = request_id(publication, sha, ["ci"])
            store.mark_dispatch(identity, {
                **ci_binding(identity, publication), "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []})
        store._seek_path(first).write_text("{not-json", encoding="utf-8")
        window = dt.date(2026, 10, 1)
        pages = store.matching_many({"one": ([first], window), "two": ([second], window),
                                     "both": ([first, second], window)})
        self.assertTrue(pages["one"]["incomplete"])
        self.assertTrue(pages["both"]["incomplete"])
        self.assertFalse(pages["two"]["incomplete"])

    def test_malformed_index_does_not_force_indexed_pages_onto_capped_scan(self):
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=5)
        store = CiRequests(self.project.root, policy)
        good, bad, unindexed = self.receipt["publication_id"], "f" * 64, "e" * 64
        with kernel_lock(store.lock):
            store._establish_empty_locked(bad)
        good_identity = request_id(good, SHA, ["ci"])
        store.mark_dispatch(good_identity, {
            **ci_binding(good_identity, good), "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []})
        bad_identity = request_id(bad, OTHER_SHA, ["ci"])
        store.mark_dispatch(bad_identity, {
            **ci_binding(bad_identity, bad), "sha": OTHER_SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []})
        store._seek_path(bad).write_text("{not-json", encoding="utf-8")
        for number in range(6):
            sha = f"{number:040x}"
            identity = request_id(unindexed, sha, ["ci"])
            write_json(store.root / f"{identity}.dispatch.json", {
                **ci_binding(identity, unindexed), "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2020-01-01T00:00:00+00:00", "attempt": 1, "covered": []})
        self.assertTrue(store.daily()["scan_stopped"])
        window = dt.date(2026, 10, 1)
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            good_only = store.matching_many({"good": ([good], window)})["good"]
        self.assertEqual(good_only, {"items": [good_identity], "incomplete": False})
        pages = store.matching_many({
            "good": ([good], window),
            "bad": ([bad], window),
            "mixed": ([good, unindexed], window)})
        self.assertEqual(pages["good"], {"items": [good_identity], "incomplete": False})
        self.assertTrue(pages["bad"]["incomplete"])
        self.assertIn(good_identity, pages["mixed"]["items"])
        self.assertTrue(pages["mixed"]["incomplete"])

    def test_quiet_certification_accepts_a_never_created_ledger(self):
        store = CiRequests(self.project.root / "never-dispatched", self.config.ci_requests)
        self.assertFalse(store.root.exists())
        self.assertEqual(store.quiet_activity(), store.activity())

    def test_unexpected_ledger_name_prevents_quiet_certification_not_exact_reads(self):
        self.request(self.context(runs()))
        store = CiRequests(self.project.root)
        self.assertIsNotNone(store.quiet_activity())
        (store.root / "unexpected.json").touch()
        self.assertIsNone(store.quiet_activity())
        self.assertTrue(store.daily()["scan_stopped"])
        state = store.exact_request_state(self.receipt["publication_id"], SHA)
        self.assertEqual(state["state"], "resolved")

    def test_invalid_indexed_marker_blocks_replay_and_overlapping_dispatch(self):
        store, identity, marker = self.pending_marker()
        publication = marker["publication_id"]
        for changes in ({"unexpected": True}, {"workflows": ["ci", "lint"]}):
            write_json(store._path(identity, "dispatch"), {**marker, **changes})
            self.assertEqual(store.exact_request_state(publication, SHA)["state"], "unknown")
            with patch("mizu.kernel.invoke") as adapter:
                for workflows in (["ci"], ["ci", "lint"]):
                    with self.assertRaisesRegex(Denied, "indexed CI dispatch marker"):
                        self.request(self.context({}), workflows=workflows)
                adapter.assert_not_called()

    def test_invalid_first_marker_cannot_reserve_or_recover(self):
        store = CiRequests(self.project.root)
        publication = self.receipt["publication_id"]
        identity = request_id(publication, SHA, ["ci"])
        marker = {**ci_binding(identity, publication), "sha": SHA,
                  "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "covered": []}
        for invalid in ([], [None], [marker], [dict(marker, attempt=True)]):
            with self.subTest(markers=invalid):
                with self.assertRaises(Denied):
                    store.mark_workflows(invalid)
                with self.assertRaises(Denied):
                    store.recover_uncommitted(identity, invalid)
        self.assertIsNone(store.pending_batch(publication))
        self.assertIsNone(store.dispatched(identity))

    def test_dispatch_does_not_proceed_when_its_index_cannot_be_written(self):
        store = CiRequests(self.project.root, self.config.ci_requests)
        publication = self.receipt["publication_id"]
        first = request_id(publication, SHA, ["ci"])
        store.mark_dispatch(first, {
            **ci_binding(first, publication), "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []})
        index = read_json(store._seek_path(publication))
        second = request_id(publication, SHA, ["lint"])
        marker = {**ci_binding(second, publication), "sha": SHA,
                  "workflows": ["lint"], "dispatched_at": "2026-10-21T00:00:00+00:00", "covered": [],
                  "attempt": 1}
        original = ci_requests.write_json

        def fail_index(path, value, **kwargs):
            if path == store._seek_path(publication):
                raise OSError("index is not writable")
            return original(path, value, **kwargs)

        with patch("mizu_development.ci_requests.write_json", fail_index):
            with self.assertRaises(OSError):
                store.mark_dispatch(second, marker)
        self.assertIsNone(store.dispatched(second))
        self.assertEqual(read_json(store._seek_path(publication)), index)

    def test_persisted_covered_revisions_require_positive_integer(self):
        publication_id = self.receipt["publication_id"]
        timestamp = "2026-10-20T23:59:00+00:00"
        for revision, accepted in ((1, True), (0, False), (True, False)):
            with self.subTest(revision=revision):
                identity = request_id(publication_id, SHA, ["ci"])
                covered = [{"id": "wi_" + "1" * 32, "rev": revision, "kind": "ci",
                            "publication_id": publication_id, "branch": "main", "sha": SHA, "checks": ["unit"]}]
                outcome = {
                    **ci_binding(identity, publication_id),
                    "sha": SHA, "workflows": ["ci"], "requested_at": timestamp,
                    "attempt": 1, "runs": runs()["runs"], "covered": covered,
                }
                dispatch = {
                    **ci_binding(identity, publication_id),
                    "sha": SHA, "workflows": ["ci"], "dispatched_at": timestamp,
                    "attempt": 1, "covered": covered,
                }
                unresolved = _unresolved_summary(dispatch, identity)
                self.assertEqual(unresolved is not None, accepted)
                store = CiRequests(self.project.root)
                write_json(store._path(identity, "dispatch"), dict(dispatch, covered=[{**covered[0], "rev": 1}]))
                write_json(store._path(identity, "request"), outcome)
                if accepted:
                    self.assertEqual(store.outcome(identity), outcome)
                else:
                    with self.assertRaises(Denied):
                        store.outcome(identity)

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
        batch = request_id(publication, SHA, ["ci", "lint"])
        identity = ci_requests.member_id(request_id(publication, SHA, ["ci"]), batch)
        marker = {**ci_binding(identity, publication), "sha": SHA,
                  "workflows": ["ci"], "dispatched_at": "2026-10-20T23:59:00+00:00", "attempt": 1, "covered": [],
                  "batch_id": batch, "batch_workflows": ["ci", "lint"]}
        outcome = {**ci_binding(identity, publication), "sha": SHA,
                   "workflows": ["ci"], "requested_at": "2026-10-21T00:01:00+00:00",
                   "attempt": 1, "covered": [],
                   "runs": [runs(workflow="ci")["runs"][0]], "batch_id": batch, "batch_workflows": ["ci", "lint"]}
        store.mark_dispatch(identity, marker)
        store.record_outcome(identity, outcome)
        # A second valid request survives every damaged neighbor.
        other_id = request_id(publication, OTHER_SHA, ["ci"])
        other_marker = {k: v for k, v in marker.items() if k not in ("batch_id", "batch_workflows")}
        other_marker.update({**ci_binding(other_id, publication), "sha": OTHER_SHA, "workflows": ["ci"]})
        store.mark_dispatch(other_id, other_marker)
        other_outcome = {k: v for k, v in outcome.items() if k not in ("batch_id", "batch_workflows")}
        other_outcome.update({**ci_binding(other_id, publication), "sha": OTHER_SHA,
                              "workflows": ["ci"], "runs": runs(OTHER_SHA)["runs"]})
        store.record_outcome(other_id, other_outcome)
        path = store.root / f"{identity}.request.json"

        def rows():
            listing = store.daily()
            return {row["request_id"]: row for day in listing["days"] for row in day["items"]}

        self.assertEqual(rows()[identity]["state"], "resolved")
        self.assertEqual(rows()[identity]["workflows"], ["ci"])
        invalid_runs = [None, [], [1], ["run"], [{}],
                        [{**outcome["runs"][0], "run_id": ""}],
                        [{**outcome["runs"][0], "run_id": "x" * 129}],
                        [{**outcome["runs"][0], "url": "x" * 4097}],
                        [{**outcome["runs"][0], "head_sha": OTHER_SHA}],
                        [outcome["runs"][0], outcome["runs"][0]],
                        [{**outcome["runs"][0], "extra": True}]]
        cases = [{"runs": value} for value in invalid_runs] + [
            {"request_id": "f" * 64}, {"publication_id": "f" * 64},
            {"sha": OTHER_SHA}, {"workflows": ["ci", "other"]},
            {"workflows": ["ci", 1]}, {"batch_id": None}, {"outcome": None}]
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

    def test_request_dates_use_the_utc_dispatch_day(self):
        for case in ("stored resolution states", "cross-day request"):
            with self.subTest(case=case):
                self.setUp()
                store = CiRequests(self.project.root)
                publication = self.receipt["publication_id"]
                identity = request_id(publication, SHA, ["ci"])
                if case == "stored resolution states":
                    marker = {**ci_binding(identity, publication),
                              "sha": SHA, "workflows": ["ci"],
                              "dispatched_at": "2026-10-21T00:30:00+09:00",
                              "attempt": 1, "covered": []}
                    store.mark_dispatch(identity, marker)
                    before = store.daily()
                    self.assertEqual(before["days"][0]["date"], "2026-10-20")
                    self.assertEqual(before["days"][0]["items"][0]["state"], "unresolved")
                    store.record_outcome(identity, {
                        **ci_binding(identity, publication),
                        "sha": SHA, "workflows": ["ci"], "runs": runs()["runs"],
                        "attempt": 1, "covered": [],
                        "requested_at": "2026-10-22T00:00:00+00:00"})
                    after = store.daily()
                    self.assertEqual(after["days"][0]["date"], "2026-10-20")
                    self.assertEqual(after["days"][0]["requests"], 1)
                    self.assertEqual(after["days"][0]["items"][0]["state"], "resolved")
                    continue
                # The provider is asked at 23:59Z on one day and answers at 00:01Z on
                # the next. The request was made on the first day, so both views count it there.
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
                with patch("mizu_development.vcs_request_tool.now", clock), \
                        patch.object(CiRequests, "mark_workflows", mark_workflows):
                    out = self.request(ctx)
                # The answer really did arrive on the next day.
                self.assertEqual(out["requested_at"], answer)
                marker = store.dispatched(identity)
                self.assertEqual(marker["dispatched_at"], dispatch)
                # The run's own record names the day the request was made.
                summary = ctx.run_evidence()["ci_requests"]
                self.assertEqual(summary["total"], 1)
                self.assertEqual(summary["requests"][0]["state"], "resolved")
                self.assertEqual(summary["requests"][0]["date"], "2026-10-20")
                # The per-day listing counts it on the same day.
                listing = store.daily()
                self.assertEqual(listing["total"], 1)
                self.assertEqual(listing["days"][0]["date"], "2026-10-20")
                self.assertEqual(listing["days"][0]["requests"], 1)
                self.assertEqual(listing["days"][0]["items"][0]["state"], "resolved")

    def test_the_daily_listing_names_a_dispatch_whose_outcome_is_unusable(self):
        cases = (
            ("names another",
             lambda identity: '{"request_id": "other", "attempt": 1, "covered": []}',
             None, False),
            ("invalid", lambda identity: "[]", Denied, True),
            ("oversized", lambda identity: json.dumps({
                "request_id": identity, "attempt": 1, "covered": [],
                "pad": "x" * (RECORD_BYTES + 1)}), LimitExceeded, False),
        )
        for name, payload, error, retries in cases:
            with self.subTest(case=name):
                self.setUp()
                ctx = self.context(runs(), poll_enabled=True)
                self.request_covered(ctx, [])
                store = CiRequests(self.project.root)
                identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
                path = store.root / f"{identity}.request.json"
                path.write_text(payload(identity), encoding="utf-8")
                if error is not None:
                    # The stored outcome is never returned unvalidated.
                    with self.assertRaises(error):
                        store.outcome(identity)
                # The dispatch marker still proves an adapter attempt began and
                # may have spent a run, so it is listed as unresolved.
                self.assert_daily_unresolved(store, identity)
                if retries:
                    # The refusal path agrees with the listing: no second run.
                    with self.assertRaises(Denied):
                        self.request(self.context(runs(), poll_enabled=True))

    def test_the_daily_listing_does_not_name_a_dispatch_whose_marker_is_invalid(self):
        # A marker that cannot be validated has no instant to date the
        # request by, so the request is not listed at all.
        store = CiRequests(self.project.root)
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        write_json(store._path(identity, "dispatch"), {
            "request_id": identity, "publication_id": "e" * 64, "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "not-an-instant", "attempt": 1, "covered": []})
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
            write_json(store._path(identity, "dispatch"), {
                **ci_binding(identity, publication),
                "sha": sha, "workflows": ["ci"], "dispatched_at": timestamp,
                "attempt": 1, "covered": []})
        undatable = request_id(publication, "a" * 40, ["ci"])
        with self.assertRaises(Denied):
            store.dispatched(undatable)
        raw = store._read(undatable, "dispatch")
        self.assertIsNone(_unresolved_summary(raw, undatable))
        daily = store.daily()
        self.assertEqual(daily["total"], 1)
        self.assertEqual(daily["days"][0]["date"], "2026-10-20")
        self.assertEqual(store.page()["total"], 1)

    def assert_run_dispatch(self, error=None):
        settings = adapter_settings(runs())
        config = dataclasses.replace(
            self.config, vcs=settings,
            drivers={**self.config.drivers, "ci_dispatch": ci_driver(settings)})
        role = dataclasses.replace(
            config.roles["worker"],
            capabilities=tuple([*config.roles["worker"].capabilities, "vcs_request"]))
        config = dataclasses.replace(config, roles={**config.roles, "worker": role})
        project = Project(config, "sample")
        self.addCleanup(project.close)
        def work(ctx, *_):
            ctx.handle("vcs_request", {"publication_id": self.receipt["publication_id"],
                                       "workflows": ["ci"]})
            if error:
                raise error("stopped after dispatch")

        engine = Engine(config, driver=ScriptDriver(work))
        runs_dir = project.root / "runs"
        if error is RuntimeError:
            with self.assertRaisesRegex(RuntimeError, "stopped after dispatch"):
                engine.run(project, "worker")
            path, = runs_dir.glob("*/error.json")
        else:
            result = engine.run(project, "worker")
            if error:
                self.assertEqual(result["bound"], "tools")
            path = runs_dir / result["run"] / "result.json"
        record = read_json(path)
        self.assertEqual(record["ci_requests"]["total"], 1)
        entry = record["ci_requests"]["requests"][0]
        self.assertEqual(entry["request_id"],
                         request_id(self.receipt["publication_id"], SHA, ["ci"]))
        self.assertEqual(entry["state"], "resolved")
        self.assertEqual(entry["workflows"], ["ci"])

    def test_run_records_name_the_requests_they_made(self):
        for error in (None, RuntimeError, ToolYieldExceeded):
            with self.subTest(error=getattr(error, "__name__", "completed")):
                self.setUp()
                self.assert_run_dispatch(error)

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
        summary = ctx.run_evidence()["ci_requests"]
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
        summary = ctx.run_evidence()["ci_requests"]
        self.assertEqual(summary["total"], 1)
        self.assertEqual(summary["requests"][0]["request_id"], identity)
        self.assertEqual(summary["requests"][0]["state"], "unresolved")
        self.assert_daily_unresolved(CiRequests(self.project.root), identity)

    def test_the_delegation_failure_record_names_the_requests_it_made(self):
        # A delegation that fails writes the child's own record; it names the
        # same CI request summary the completed delegation record carries.
        config = dataclasses.replace(self.config, vcs=adapter_settings(runs()))
        roles = dict(config.roles)
        roles["worker"] = dataclasses.replace(
            roles["worker"],
            capabilities=tuple([*roles["worker"].capabilities, "delegate", "vcs_request"]))
        roles["helper"] = dataclasses.replace(
            roles["searcher"], name="helper", child_modes=("delegate",), capabilities=("files", "read", "finish"))
        config = dataclasses.replace(config, roles=roles)
        def work(ctx, *_):
            if ctx.role.name == "helper":
                raise RuntimeError("the child failed")
            ctx.handle("child", {"mode": "delegate", "roles": ["helper"], "request": "spend a CI run"})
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
                **ci_binding(identity, other), "sha": sha,
                "workflows": ["ci"], "dispatched_at": "2026-01-01T00:00:00+00:00", "attempt": 1, "covered": []})
        self.assertTrue(store.daily()["scan_stopped"])

    def published_head(self):
        """Publish through the real prepare/dispatch/complete receipt path."""
        publication = Publication(self.project.root, "e" * 40, "2" * 64, "published",
                                  "push", projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        return publication.complete(intent, SHA)

    def test_creation_proofs_and_lookups_never_scan_markers(self):
        instant = dt.datetime(2026, 10, 22, tzinfo=dt.timezone.utc)
        for case in ("published receipt", "establish locked", "first dispatch"):
            with self.subTest(case=case):
                self.setUp()
                policy = dataclasses.replace(self.config.ci_requests,
                                             name_processing_limit=100, record_limit=100)
                store = CiRequests(self.project.root, policy)
                self.over_cap_ledger(store)
                if case == "establish locked":
                    publication_id = "c" * 64
                    with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")), \
                            patch.object(store, "_read", side_effect=AssertionError("dispatch read used")):
                        store._establish_empty_locked(publication_id)
                        self.assertEqual(read_json(store._seek_path(publication_id)), {
                            "version": ci_requests.SEEK_VERSION, "publication_id": publication_id,
                            "entries": [], "entries_digest": digest(canonical([]))})
                        page = store.matching([publication_id], not_before=instant)
                    self.assertEqual(page, {"items": [], "incomplete": False})
                    continue
                publication = self.published_head()["publication_id"]
                if case == "published receipt":
                    self.write_activity()  # An unrelated observation after creation cannot matter.
                    self.assertEqual(read_json(store._seek_path(publication)), {
                        "version": ci_requests.SEEK_VERSION, "publication_id": publication,
                        "entries": [], "entries_digest": digest(canonical([]))})
                    # The operator's fixed check: no_evidence=true / may_be_incomplete=false.
                    with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")), \
                            patch.object(store, "_read", side_effect=AssertionError("dispatch read used")):
                        page = store.matching_many({"head": ([publication], instant)})["head"]
                    self.assertEqual(page, {"items": [], "incomplete": False})
                    continue
                identity = request_id(publication, SHA, ["ci"])
                store.mark_dispatch(identity, {
                    **ci_binding(identity, publication), "sha": SHA,
                    "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00",
                    "attempt": 1, "covered": []})
                entry = {"request_id": identity, "date": "2026-10-20"}
                self.assertEqual(read_json(store._seek_path(publication))["entries"], [entry])
                # A replay of creation is create-only: it cannot clobber a grown index.
                with kernel_lock(store.lock):
                    store._establish_empty_locked(publication)
                self.assertEqual(read_json(store._seek_path(publication))["entries"], [entry])
                with self.assertRaises(Denied):
                    store._establish_empty_locked("not-a-publication-id")
                with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
                    page = store.matching_many(
                        {"head": ([publication], dt.date(2026, 10, 20))})["head"]
                self.assertEqual(page, {"items": [identity], "incomplete": False})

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
            **ci_binding(identity, publication), "sha": SHA,
            "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []})
        self.assertNotEqual(store.activity(), before)

    def test_dispatch_racing_the_receipt_write_grows_the_empty_proof(self):
        # The empty proof is created before the receipt is exposed. A dispatch
        # in that window must wait for the CI writer lock and grow the proof,
        # never be hidden by it, even when the shared scan budget is exhausted.
        policy = dataclasses.replace(self.config.ci_requests,
                                     name_processing_limit=100, record_limit=100)
        store = CiRequests(self.project.root, policy)
        self.over_cap_ledger(store)
        publication = Publication(self.project.root, "e" * 40, "2" * 64, "published",
                                  "push", projection=public_source_identity({}))
        publication_id = publication.id
        identity = request_id(publication_id, SHA, ["ci"])
        marker = {**ci_binding(identity, publication_id), "sha": SHA,
                  "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []}
        in_window = threading.Event()
        window_done = threading.Event()
        problems = []
        real_write = Publication._write

        def write_with_race(publication_store, kind, record):
            result = real_write(publication_store, kind, record)
            if kind == "receipt" and publication_store.id == publication_id:
                if not store._seek_path(publication_id).exists():
                    problems.append("proof missing before the receipt was committed")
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
                                     policy=EvidenceBounds(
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

class ExactRequestStateTests(PublicationFixture):
    """Bounded read-only exact-receipt CI request state."""

    def setUp(self):
        super().setUp()
        self.store = CiRequests(self.project.root, self.config.ci_requests)

    def marker(self, identity, publication_id, sha, attempt=1):
        return {**ci_binding(identity, publication_id),
                "sha": sha, "workflows": ["ci"],
                "dispatched_at": f"2026-10-20T00:00:{attempt:02d}+00:00",
                "attempt": attempt, "covered": []}

    def seek_files(self):
        seek = self.project.root / "evidence" / "ci-requests" / "seek"
        try:
            return sorted(path.name for path in seek.iterdir())
        except FileNotFoundError:
            return []

    def assert_exact_state(self, pub, sha, expected, *, request_ids=None, truncated=None):
        state = self.store.exact_request_state(pub, sha)
        if request_ids is not None and truncated is not None:
            self.assertEqual(state, {"state": expected, "request_ids": request_ids,
                                     "truncated": truncated})
        else:
            self.assertEqual(state["state"], expected)
            if request_ids is not None:
                self.assertEqual(state["request_ids"], request_ids)
        return state

    def test_not_requested_reports_empty_state(self):
        cases = (("no request", None, SHA), ("other sha", SHA, OTHER_SHA))
        for name, marker_sha, query_sha in cases:
            with self.subTest(case=name):
                self.setUp()
                pub = self.receipt["publication_id"]
                if marker_sha is not None:
                    identity = request_id(pub, marker_sha, ["ci"])
                    self.store.mark_dispatch(identity, self.marker(identity, pub, marker_sha))
                self.assert_exact_state(pub, query_sha, "not_requested",
                                        request_ids=[], truncated=False)

    def test_read_only_exact_state_never_writes_or_scans(self):
        for case in ("missing index", "no request"):
            with self.subTest(case=case):
                self.setUp()
                pub = self.receipt["publication_id"]
                before = self.seek_files()
                target = (self.project.root / "evidence" / "ci-requests"
                          / "seek" / f"{pub}.json")
                if case == "missing index":
                    target.unlink()
                    self.assertEqual(self.seek_files(),
                                     [name for name in before if name != target.name])
                with patch("mizu_development.ci_requests.CiRequests.daily",
                           side_effect=AssertionError("no daily scan")), \
                        patch("mizu_development.vcs_responses.read_via",
                              side_effect=AssertionError("no adapter")), \
                        patch("mizu_development.ci_requests.CiRequests.mark_dispatch",
                              side_effect=AssertionError("no write")), \
                        patch("mizu_development.ci_requests.CiRequests.record_outcome",
                              side_effect=AssertionError("no write")):
                    if case == "missing index":
                        self.assert_exact_state(pub, SHA, "unknown", request_ids=[])
                    else:
                        self.assert_exact_state(pub, SHA, "not_requested")
                if case == "missing index":
                    # Read-only: the missing proof is never established here.
                    self.assertFalse(target.exists())
                else:
                    self.assertEqual(self.seek_files(), before)

    def test_unresolved_not_dispatched_and_resolved_report_identity(self):
        cases = (
            ("unresolved", None),
            ("not_dispatched", {"outcome": "not_dispatched",
                                "reason_code": "pre_dispatch_refusal", "runs": []}),
            ("resolved", {"runs": [{"workflow": "ci", "run_id": "r1",
                                    "head_sha": SHA, "url": "https://ci.invalid/1"}]}),
        )
        for expected, extra in cases:
            with self.subTest(state=expected):
                self.setUp()
                pub = self.receipt["publication_id"]
                identity = request_id(pub, SHA, ["ci"])
                self.store.mark_dispatch(identity, self.marker(identity, pub, SHA))
                if extra is not None:
                    self.store.record_outcome(identity, {
                        **ci_binding(identity, pub), "sha": SHA,
                        "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
                        "attempt": 1, "covered": [], **extra})
                self.assert_exact_state(pub, SHA, expected, request_ids=[identity],
                                        truncated=False)

    def test_invalid_marker_or_outcome_reports_unknown_never_not_requested(self):
        for evidence in ("marker", "outcome", "retirement journal"):
            with self.subTest(evidence=evidence):
                self.setUp()
                pub = self.receipt["publication_id"]
                if evidence == "retirement journal":
                    from mizu_development.ci_requests import SEEK_RETIRE, RETIRE_VERSION
                    path = self.project.root / "evidence" / "ci-requests" / "seek" / SEEK_RETIRE
                    write_json(path, {"version": RETIRE_VERSION, "pending": [pub]})
                    self.assert_exact_state(pub, SHA, "unknown")
                    path.write_bytes(b"corrupt")
                    self.assert_exact_state(pub, SHA, "unknown")
                    continue
                identity = request_id(pub, SHA, ["ci"])
                marker = self.marker(identity, pub, SHA)
                self.store.mark_dispatch(identity, marker)
                if evidence == "marker":
                    path = self.project.root / "evidence" / "ci-requests" / f"{identity}.dispatch.json"
                    path.write_text(json.dumps({**marker, "sha": OTHER_SHA}))
                else:
                    self.store.record_outcome(identity, {
                        **ci_binding(identity, pub), "sha": SHA,
                        "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
                        "attempt": 1, "covered": [], "outcome": "not_dispatched",
                        "reason_code": "pre_dispatch_refusal", "runs": []})
                    # Corrupt the outcome so validation fails but the marker still proves an attempt.
                    path = self.project.root / "evidence" / "ci-requests" / f"{identity}.request.json"
                    bad = json.loads(path.read_text())
                    bad["reason_code"] = "bogus"
                    path.write_text(json.dumps(bad))
                with patch("mizu_development.ci_requests.CiRequests.daily",
                           side_effect=AssertionError("no daily scan")):
                    self.assert_exact_state(pub, SHA, "unknown")

    def test_display_is_bounded_to_eight_newest(self):
        identities = []
        for attempt in range(1, 10):
            identity = request_id(self.receipt["publication_id"], SHA, ["ci"], attempt)
            marker = self.marker(identity, self.receipt["publication_id"], SHA, attempt=attempt)
            self.store.mark_dispatch(identity, marker)
            identities.append(identity)
        state = self.assert_exact_state(self.receipt["publication_id"], SHA, "unresolved")
        self.assertEqual(len(state["request_ids"]), 8)
        self.assertTrue(state["truncated"])
        self.assertEqual(state["request_ids"], identities[-1:-9:-1])

    def test_any_reservation_journal_blocks_not_requested(self):
        from mizu_development.ci_requests import RESERVE_VERSION
        for case in ("pending", "invalid", "matching entry", "other sha"):
            with self.subTest(case=case):
                self.setUp()
                pub = self.receipt["publication_id"]
                identity = request_id(pub, SHA, ["ci"])
                reserve_path = self.store._reserve_path(pub)
                reserve_path.parent.mkdir(parents=True, exist_ok=True)
                if case == "invalid":
                    reserve_path.write_text("not-json")
                    before = None
                else:
                    sha = OTHER_SHA if case == "other sha" else SHA
                    if case == "matching entry":
                        self.store.mark_dispatch(identity, self.marker(identity, pub, SHA))
                    marker = self.marker(request_id(pub, sha, ["ci"]), pub, sha)
                    write_json(reserve_path, {
                        "version": RESERVE_VERSION, "batch": request_id(pub, sha, ["ci"]),
                        "publication_id": pub, "sha": sha, "attempt": 1, "markers": [marker]})
                    before = self.seek_files()
                with patch("mizu_development.ci_requests.CiRequests.daily",
                           side_effect=AssertionError("no daily scan")), \
                        patch("mizu_development.vcs_responses.read_via",
                              side_effect=AssertionError("no adapter")), \
                        patch("mizu_development.ci_requests.CiRequests.mark_dispatch",
                              side_effect=AssertionError("no write")), \
                        patch("mizu_development.ci_requests.CiRequests.record_outcome",
                              side_effect=AssertionError("no write")):
                    state = self.assert_exact_state(pub, SHA, "unknown")
                self.assertNotEqual(state["state"], "not_requested")
                if case == "pending":
                    self.assertEqual(state["request_ids"], [])
                    self.assertTrue(reserve_path.exists())
                    self.assertEqual(self.seek_files(), before)
                if case == "matching entry":
                    self.assertIn(identity, state["request_ids"])

    def test_sibling_evidence_precedence_and_uncertainty(self):
        for case in ("mixed resolved", "corrupt sibling", "stale index date"):
            with self.subTest(case=case):
                self.setUp()
                pub = self.receipt["publication_id"]
                first = request_id(pub, SHA, ["ci"], 1)
                second = request_id(pub, SHA, ["ci"], 2)
                self.store.mark_dispatch(first, self.marker(first, pub, SHA, attempt=1))
                if case == "mixed resolved":
                    self.store.mark_dispatch(second, self.marker(second, pub, SHA, attempt=2))
                    self.store.record_outcome(second, {
                        **ci_binding(second, pub), "sha": SHA,
                        "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
                        "attempt": 2, "covered": [],
                        "runs": [{"workflow": "ci", "run_id": "r1", "head_sha": SHA,
                                  "url": "https://ci.invalid/1"}]})
                    state = self.assert_exact_state(pub, SHA, "unresolved")
                    # Unresolved pending work is never hidden by a sibling resolved entry.
                    self.assertIn(first, state["request_ids"])
                    self.assertIn(second, state["request_ids"])
                    continue
                self.store.record_outcome(first, {
                    **ci_binding(first, pub), "sha": SHA,
                    "workflows": ["ci"], "requested_at": "2026-10-20T00:01:00+00:00",
                    "attempt": 1, "covered": [],
                    "runs": [{"workflow": "ci", "run_id": "r1", "head_sha": SHA,
                              "url": "https://ci.invalid/1"}]})
                if case == "corrupt sibling":
                    self.store.mark_dispatch(second, self.marker(second, pub, SHA, attempt=2))
                    # Corrupt the sibling marker so its SHA cannot be established.
                    path = self.project.root / "evidence" / "ci-requests" / f"{second}.dispatch.json"
                    bad = dict(self.marker(second, pub, SHA, attempt=2))
                    bad["sha"] = OTHER_SHA
                    path.write_text(json.dumps(bad))
                else:
                    # Stale the index date: the indexed entry no longer matches its marker.
                    seek_path = (self.project.root / "evidence" / "ci-requests"
                                 / "seek" / f"{pub}.json")
                    record = json.loads(seek_path.read_text())
                    record["entries"][0]["date"] = "2026-10-21"
                    record["entries_digest"] = digest(canonical(record["entries"]))
                    seek_path.write_text(json.dumps(record))
                with patch("mizu_development.ci_requests.CiRequests.daily",
                           side_effect=AssertionError("no daily scan")):
                    state = self.assert_exact_state(pub, SHA, "unknown")
                if case == "corrupt sibling":
                    self.assertIn(first, state["request_ids"])

    def test_lower_limit_restricts_retirement_growth_not_cleanup(self):
        tight = CiRequests(self.project.root, EvidenceBounds(record_limit=1))
        with patch.object(CiRequests, "_unlink_unowned_locked", side_effect=OSError):
            self.store._seek_retire("a" * 64)
            tight._seek_retire("b" * 64)
            self.assertEqual(tight._seek_pending_read(), (["a" * 64], False))
            self.store._seek_retire("b" * 64)
        self.assertEqual(tight.retry_retire_pending(), 2)
        self.assertFalse(tight._seek_pending_path().exists())
