"""Stage-3 proof: the live writer appends replayable work-item seeds and transitions."""
import json
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

import support  # noqa: F401
from support import DevelopmentWorkFixture, bind_delivery
from mizu.config import load
from mizu.errors import Denied
from mizu.kernel.queue_query import query_queue
from mizu.project import Project

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
sys.path.insert(0, str(ROOT / "examples" / "development"))
import convert_work
import work_view
import work_writer
import work_wait_results
from work_completion_evidence import HOLDER_ATTESTATION


class WorkWriterTests(DevelopmentWorkFixture):
    def messages(self):
        return work_view.read_global_messages(
            lambda query: query_queue(
                self.project.kernel_queues, query["queue"], "operator",
                query=query["query"], cursor=query.get("cursor")),
            pages=4,
        )

    def object_wait_query(self, request):
        return query_queue(
            self.project.kernel_queues, request["queue"], "operator",
            query=request["query"], cursor=request.get("cursor"))

    def _doing_with_wait_overlay(self, key, title):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key=key, title=title)
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="Start")
        stale_view = dict(work_view.project(self.messages(), SCHEMA)[0])
        overlay = work_writer.append_wait(
            self.project.kernel_queues, SCHEMA, previous=stale_view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            wait={"kind": "deadline", "at": "2036-01-01T00:00:00+00:00"})
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((view["rev"], view["status"]), (2, "doing"))
        self.assertIsNotNone(view.get("wait"))
        return seed, doing, overlay, view, stale_view

    def test_work_generic_write_refused_but_writer_path_allowed(self):
        store = self.project.kernel_queues
        self.assertFalse(store.queues["work"].generic_write)
        with self.assertRaises(Denied):
            store.append_generic("work", {"kind": "item", "rev": 1}, "role:worker")
        # The existing validated work_writer path uses the trusted append and
        # still works on work; native work tools remain the current authority.
        written = work_writer.append_seed(
            store, SCHEMA, actor="worker",
            idempotency_key="generic-gate", title="Gate title")
        self.assertEqual(written["message"]["author"], "role:worker")

    def test_seed_matches_store_create_and_exact_retry_is_idempotent(self):
        stored = self.project.work_items.create(
            actor="worker", idempotency_key="seed-key", title="Seed title",
            origin="insight:123", description="Seed description",
            scope="Seed scope",
        )["record"]["work_item"]
        kwargs = dict(
            actor="worker", idempotency_key="seed-key", title="Seed title",
            origin="insight:123", description="Seed description",
            scope="Seed scope", now=stored["created_at"],
        )
        written = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, **kwargs)
        self.assertEqual(written["item"], stored)
        self.assertEqual(written["message"]["author"], "role:worker")
        expected_body = convert_work.chain_body(
            stored, stored["id"], 1, "item", SCHEMA, creator="worker")
        expected_body.pop("created_at")
        self.assertEqual(written["message"]["body"], expected_body)

        retry = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, **kwargs)
        self.assertEqual(retry["message"], written["message"])
        rows = self.messages()
        self.assertEqual([row["id"] for row in rows], [written["message"]["id"]])

        view = work_view.project(rows, SCHEMA)[0]
        self.assertEqual(view["item"], stored["id"])
        self.assertEqual(view["kind"], "item")
        self.assertEqual(view["rev"], 1)
        self.assertEqual(view["status"], "open")
        self.assertEqual(view["title"], stored["title"])
        self.assertEqual(view["creator"], "worker")
        self.assertEqual(json.loads(view["origin"]), stored["origin"])
        self.assertEqual(view["body"], stored["description"])
        self.assertEqual(view["scope"], stored["scope"])
        self.assertEqual(view["created_at"], stored["created_at"])

    def snapshot_lookup(self, key):
        try:
            return self.project.snapshots.binding(key)
        except Exception:
            return None

    def make_snapshot(self, run, extra_verification=None):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": run}
        if extra_verification is not None:
            verification.update(extra_verification)
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run=run, outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def configure_holder_attestation(self):
        text = self.file.read_text()
        marker = "[completion_evidence.by_role]\n"
        self.assertIn(marker, text)
        self.file.write_text(text.replace(
            marker, marker + 'worker = "holder_attestation_v1"\n', 1))
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)

    def test_delivery_binding_matches_store_and_replays(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="binding-key", title="Binding title",
            description="Binding description", scope="Binding scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("binding-run")
        stored_binding = bind_delivery(self.project, stored_seed["id"],
                                       snapshot["id"], expected_rev=2)
        self.assertEqual(stored_binding["rev"], 3)

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="binding-key", title="Binding title",
            description="Binding description", scope="Binding scope",
            now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", now=stored_doing["updated_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = len(self.messages())
        common = dict(previous=previous, previous_event_id=doing["message"]["id"],
                      expected_rev=2, actor="worker",
                      now=stored_binding["updated_at"],
                      snapshot={"id": snapshot["id"],
                                "code_digest": snapshot["code_digest"]})
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "delivery binding requires a trusted snapshot lookup"):
            work_writer.append_binding(self.project.kernel_queues, SCHEMA, **common)
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "delivery binding snapshot is missing"):
            work_writer.append_binding(
                self.project.kernel_queues, SCHEMA,
                snapshot_lookup=lambda key: None, **common)
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "delivery binding snapshot binding mismatch"):
            work_writer.append_binding(
                self.project.kernel_queues, SCHEMA,
                snapshot_lookup=lambda key: {"id": snapshot["id"],
                                             "code_digest": "b" * 64},
                **common)
        self.assertEqual(len(self.messages()), before)
        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA,
            snapshot_lookup=self.snapshot_lookup, **common)

        expected_body = convert_work.chain_body(
            stored_binding, stored_seed["id"], 3, "transition", SCHEMA,
            previous=stored_doing, status="doing")
        self.assertEqual(binding["message"]["body"], expected_body)
        self.assertEqual(binding["message"]["author"], "role:worker")
        self.assertEqual(binding["message"]["refs"], [doing["message"]["id"]])
        self.assertEqual(binding["record"]["updated_at"],
                         binding["message"]["at"])

        lookup = lambda key: ({"id": snapshot["id"], "code_digest": snapshot["code_digest"]}
                              if key == snapshot["id"] else None)
        view = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lookup)[0]
        self.assertEqual((view["rev"], view["status"], view["holder"]),
                         (3, "doing", "role:worker"))
        self.assertEqual(view["delivery_schema"], 1)
        self.assertEqual(json.loads(view["delivery"]), stored_binding["delivery"])

        (self.project.snapshots.root / "snapshots" / (snapshot["id"] + ".json")).unlink()
        retry = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            now="2036-01-01T00:00:00+00:00")
        self.assertEqual(retry["message"], binding["message"])
        self.assertEqual(retry["record"], binding["record"])

    def test_blocked_items_reopen_or_resume_without_a_proof_bundle(self):
        deadline = "2036-01-01T00:00:00+00:00"
        stored = self.project.work_items.create(
            actor="worker", idempotency_key="blocked-reopen",
            title="Blocked reopen")["record"]["work_item"]
        self.project.work_items.transition(
            stored["id"], expected_rev=1, status="doing", actor="worker")
        self.project.work_items.transition(
            stored["id"], expected_rev=2, status="blocked", actor="worker",
            reason="Wait for deadline", wait={"kind": "deadline", "at": deadline})
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blocked-reopen", title="Blocked reopen",
            now=stored["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="Start")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for deadline",
            wait={"kind": "deadline", "at": deadline})
        stored_open = self.project.work_items.transition(
            stored["id"], expected_rev=3, status="open", actor="worker",
            reason="Deadline passed")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        opened = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            status="open", actor="worker", reason="Deadline passed",
            now=stored_open["updated_at"])
        expected = next(message["body"] for message in convert_work.chain_plan(
            self.project.root, stored["id"], SCHEMA)[1]
            if message["body"]["kind"] == "transition"
            and message["body"]["rev"] == 4)
        self.assertEqual(opened["message"]["body"], expected)
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((view["rev"], view["status"], view.get("wait")),
                         (4, "open", None))

        second = self.project.work_items.create(
            actor="worker", idempotency_key="blocked-resume",
            title="Blocked resume")["record"]["work_item"]
        self.project.work_items.transition(
            second["id"], expected_rev=1, status="doing", actor="worker")
        self.project.work_items.transition(
            second["id"], expected_rev=2, status="blocked", actor="worker",
            reason="Wait for deadline", wait={"kind": "deadline", "at": deadline})
        second_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blocked-resume", title="Blocked resume",
            now=second["created_at"])
        second_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == second["id"])
        second_doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=second_view,
            previous_event_id=second_seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="Start")
        second_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == second["id"])
        second_blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=second_view,
            previous_event_id=second_doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for deadline",
            wait={"kind": "deadline", "at": deadline})
        second_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == second["id"])
        resumed = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=second_view,
            previous_event_id=second_blocked["message"]["id"], expected_rev=3,
            status="doing", actor="worker", reason="Resume after deadline")
        view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == second["id"])
        self.assertEqual((view["rev"], view["status"], view.get("wait")),
                         (4, "doing", None))
        self.assertEqual(view["holder"], "role:worker")
        retry = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=second_view,
            previous_event_id=second_blocked["message"]["id"], expected_rev=3,
            status="doing", actor="worker", reason="Resume after deadline",
            now="2036-01-02T00:00:00+00:00")
        self.assertEqual(retry["message"], resumed["message"])
        self.assertEqual(retry["record"], resumed["record"])

    def test_resolution_preserves_delivery_binding(self):
        baseline = self.make_snapshot("resolution-binding-baseline")
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="resolution-binding",
            title="Resolution binding", scope="Binding scope",
        )["record"]["work_item"]
        doing_store = self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        binding_store = bind_delivery(self.project, waiter["id"],
                                      baseline["id"], expected_rev=2)
        blocked_store = self.project.work_items.transition(
            waiter["id"], expected_rev=3, status="blocked", actor="worker",
            reason="Wait for changed code",
            wait={"kind": "code_change"})
        (self.project.workspace / "resolution-binding-changed.txt").write_text(
            "changed\n", encoding="utf-8")
        changed = self.make_snapshot("resolution-binding-changed")
        lookup = lambda key: ({"id": baseline["id"],
                               "code_digest": baseline["code_digest"]}
                              if key == baseline["id"] else
                              {"id": changed["id"],
                               "code_digest": changed["code_digest"]}
                              if key == changed["id"] else None)
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="resolution-binding", title="Resolution binding",
            scope="Binding scope", now=waiter["created_at"])
        previous = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lookup)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", now=doing_store["updated_at"])
        previous = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lookup)[0]
        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": baseline["id"], "code_digest": baseline["code_digest"]},
            now=binding_store["updated_at"],
            snapshot_lookup=self.snapshot_lookup)
        previous = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lookup)[0]
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=binding["message"]["id"], expected_rev=3,
            actor="worker", reason="Wait for changed code",
            wait={"kind": "code_change", "digest": baseline["code_digest"]},
            now=blocked_store["updated_at"])
        evidence = {"snapshot_id": changed["id"],
                    "code_digest": changed["code_digest"]}
        previous = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lookup)[0]
        resolved = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=blocked["message"]["id"], expected_rev=4,
            actor="worker", evidence=evidence)
        view = work_view.project(self.messages(), SCHEMA,
                                 snapshot_lookup=lookup)[0]
        self.assertEqual((view["rev"], view["status"]), (5, "open"))
        self.assertEqual(view["wait_resolution"]["evidence"], evidence)
        self.assertEqual(json.loads(view["delivery"]), binding_store["delivery"])
        self.assertEqual(resolved["record"]["delivery"], binding_store["delivery"])

    def test_proposal_wait_carries_exact_endpoints(self):
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="proposal-wait",
            title="Proposal wait")["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="proposal-wait", title="Proposal wait",
            now=waiter["created_at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        wait = {
            "kind": "proposal_merged", "publication_id": "a" * 64,
            "proposal_id": "forge:owner/repo#1",
            "head": {"repo": "owner/repo", "ref": "refs/pull/1/head",
                     "sha": "b" * 40},
            "base": {"repo": "owner/repo", "ref": "main", "sha": "c" * 40},
        }
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing_view = view
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for merge", wait=wait)
        self.assertEqual(blocked["wait"], wait)
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(view["wait"], wait)
        retry = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for merge", wait=wait,
            now="2036-01-02T00:00:00+00:00")
        self.assertEqual(retry["message"], blocked["message"])

        for bad in (
            {**wait, "publication_id": "a" * 40},
            {**wait, "proposal_id": ""},
            {**wait, "head": {**wait["head"], "sha": "bad"}},
            {**wait, "base": {**wait["base"], "ref": "/bad"}},
            {**wait, "head": {**wait["head"], "extra": True}},
            {**wait, "proposal_id": "bad\x85id"},
            {**wait, "head": {**wait["head"], "repo": "   "}},
            {**wait, "head": {**wait["head"], "repo": "a\x85b"}},
        ):
            with self.subTest(bad=bad), self.assertRaisesRegex(
                    convert_work.ConversionError, "proposal"):
                work_writer.append_blocked(
                    self.project.kernel_queues, SCHEMA, previous=doing_view,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", reason="Bad wait", wait=bad)

    def test_ci_waits_carry_their_normalized_projection(self):
        from mizu.ci_waits import normalize_publication
        snapshot = self.make_snapshot("ci-wait-projection")
        publication = {
            "kind": "publication_ci", "snapshot_id": snapshot["id"],
            "code_digest": snapshot["code_digest"], "branch": "mizu",
            "checks": ["unit", "lint"],
        }
        expected = normalize_publication(
            {"kind": "publication_ci", "snapshot_id": snapshot["id"],
             "checks": ["unit", "lint"]},
            snapshots=self.project.snapshots, branch="mizu")
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="publication-wait",
            title="Publication wait")["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="publication-wait", title="Publication wait",
            now=waiter["created_at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing_view = view
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for publication CI",
            wait=publication)
        self.assertEqual(blocked["wait"], expected)
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(view["wait"], expected)
        retry = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for publication CI",
            wait=publication, now="2036-01-02T00:00:00+00:00")
        self.assertEqual(retry["message"], blocked["message"])
        self.project.work_items.transition(
            waiter["id"], expected_rev=2, status="open", actor="worker",
            reason="Release store slot")

        second = self.project.work_items.create(
            actor="worker", idempotency_key="receipt-wait",
            title="Receipt wait")["record"]["work_item"]
        self.project.work_items.transition(
            second["id"], expected_rev=1, status="doing", actor="worker")
        second_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="receipt-wait", title="Receipt wait",
            now=second["created_at"])
        second_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == second["id"])
        second_doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=second_view,
            previous_event_id=second_seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        second_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == second["id"])
        second_doing_view = second_view
        receipt_wait = {"kind": "ci", "publication_id": "a" * 64,
                        "branch": "mizu", "sha": "b" * 40,
                        "checks": ["unit", "lint"]}
        receipt = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=second_view,
            previous_event_id=second_doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for receipt CI", wait=receipt_wait)
        self.assertEqual(receipt["wait"]["checks"], ["lint", "unit"])
        view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == second["id"])
        self.assertEqual(view["wait"]["checks"], ["lint", "unit"])

        for bad in ({**publication, "checks": ["unit", "unit"]},
                    {**publication, "checks": ["unit", "bad\x85"]},
                    {**publication, "branch": "bad\x85branch"},
                    {**publication, "branch": "bad\u202ebranch"}):
            with self.subTest(bad=bad), self.assertRaisesRegex(
                    convert_work.ConversionError,
                    "CI wait|CI check|invalid CI wait branch"):
                work_writer.append_blocked(
                    self.project.kernel_queues, SCHEMA, previous=doing_view,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", reason="Bad wait", wait=bad)
        for bad in ({**receipt_wait, "publication_id": "a" * 40},
                    {**receipt_wait, "sha": "bad"},
                    {**receipt_wait, "checks": ["unit", "bad\x85"]}):
            with self.subTest(bad=bad), self.assertRaisesRegex(
                    convert_work.ConversionError,
                    "ci wait requires|CI wait check"):
                work_writer.append_blocked(
                    self.project.kernel_queues, SCHEMA,
                    previous=second_doing_view,
                    previous_event_id=second_doing["message"]["id"],
                    expected_rev=2, actor="worker", reason="Bad wait", wait=bad)

    def test_receipt_resolution_binds_its_result_row(self):
        observed_at = "2026-12-10T06:46:00+00:00"
        resolved_at = "2026-12-10T06:46:01+00:00"
        publication_id = "a" * 64
        sha = "b" * 40
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="receipt-resolution",
            title="Receipt resolution")["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="receipt-resolution", title="Receipt resolution",
            now=waiter["created_at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        wait = {"kind": "ci", "publication_id": publication_id,
                "branch": "mizu", "sha": sha, "checks": ["unit"]}
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for receipt CI", wait=wait)
        detail = {"kind": "ci", "conclusion": "success", "checks": []}
        result = work_wait_results.build_result(
            "ci", blocked["message"], holder="role:worker",
            observed_at=observed_at, detail=detail)
        result_row = self.project.kernel_queues.append(
            "work_wait_results", result["body"], "host",
            refs=result["refs"], id=result["id"], now=observed_at)
        evidence = {"result_id": result["id"], "observed_at": observed_at,
                    "detail": detail}
        blocked_view = work_view.project(self.messages(), SCHEMA)[0]
        lookup = {result_row["id"]: result_row}.get
        resolved = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=blocked_view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            actor="worker", evidence=evidence, now=resolved_at,
            message_lookup=lookup)
        self.assertEqual(resolved["message"]["refs"],
                         [blocked["message"]["id"], result["id"]])
        view = work_view.project(self.messages(), SCHEMA,
                                 message_lookup=lookup)[0]
        self.assertEqual((view["rev"], view["status"], view.get("wait")),
                         (4, "open", None))
        self.assertEqual(view["wait_resolution"]["evidence"], evidence)
        retry = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=blocked_view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            actor="worker", evidence=evidence,
            now="2036-01-02T00:00:00+00:00",
            message_lookup=lookup)
        self.assertEqual(retry["message"], resolved["message"])
        self.assertEqual(retry["record"], resolved["record"])

        for bad in (
            {"result_id": "bad", "observed_at": observed_at, "detail": detail},
            {"result_id": result["id"], "observed_at": "bad", "detail": detail},
            {"result_id": result["id"], "observed_at": observed_at, "detail": []},
            {"result_id": result["id"], "observed_at": observed_at,
             "detail": detail, "extra": True},
        ):
            with self.subTest(bad=bad), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_resolution(
                    self.project.kernel_queues, SCHEMA, previous=blocked_view,
                    previous_event_id=blocked["message"]["id"], expected_rev=3,
                    actor="worker", evidence=bad)

    def test_receipt_resolution_covers_publication_and_proposal(self):
        waits = {
            "publication": {
                "kind": "publication_ci", "snapshot_id": "d" * 64,
                "code_digest": "e" * 64, "branch": "mizu",
                "checks": ["unit"],
            },
            "proposal": {
                "kind": "proposal_merged", "publication_id": "f" * 64,
                "proposal_id": "forge:owner/repo#2",
                "head": {"repo": "owner/repo", "ref": "refs/pull/2/head",
                         "sha": "1" * 40},
                "base": {"repo": "owner/repo", "ref": "main", "sha": "2" * 40},
            },
        }
        result_kinds = {"publication": "ci", "proposal": "proposal_merged"}
        lookup = {}
        for name, wait in waits.items():
            with self.subTest(name=name):
                suffix = "resolution-" + name
                item = self.project.work_items.create(
                    actor="worker", idempotency_key=suffix,
                    title="Receipt resolution " + name)["record"]["work_item"]
                self.project.work_items.transition(
                    item["id"], expected_rev=1, status="doing", actor="worker")
                seed = work_writer.append_seed(
                    self.project.kernel_queues, SCHEMA, actor="worker",
                    idempotency_key=suffix, title="Receipt resolution " + name,
                    now=item["created_at"])
                view = next(view for view in work_view.project(
                    self.messages(), SCHEMA, message_lookup=lookup.get)
                    if view["item"] == item["id"])
                doing = work_writer.append_transition(
                    self.project.kernel_queues, SCHEMA, previous=view,
                    previous_event_id=seed["message"]["id"], expected_rev=1,
                    status="doing", actor="worker")
                view = next(view for view in work_view.project(
                    self.messages(), SCHEMA, message_lookup=lookup.get)
                    if view["item"] == item["id"])
                blocked = work_writer.append_blocked(
                    self.project.kernel_queues, SCHEMA, previous=view,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", reason="Wait for receipt", wait=wait)
                detail = {"kind": result_kinds[name], "state": "terminal"}
                result = work_wait_results.build_result(
                    result_kinds[name], blocked["message"], holder="role:worker",
                    observed_at="2026-12-10T06:47:00+00:00", detail=detail)
                row = self.project.kernel_queues.append(
                    "work_wait_results", result["body"], "host",
                    refs=result["refs"], id=result["id"],
                    now="2026-12-10T06:47:00+00:00")
                lookup[row["id"]] = row
                blocked_view = next(view for view in work_view.project(
                    self.messages(), SCHEMA, message_lookup=lookup.get)
                    if view["item"] == item["id"])
                work_writer.append_resolution(
                    self.project.kernel_queues, SCHEMA, previous=blocked_view,
                    previous_event_id=blocked["message"]["id"], expected_rev=3,
                    actor="worker",
                    evidence={"result_id": result["id"],
                              "observed_at": "2026-12-10T06:47:00+00:00",
                              "detail": detail},
                    now="2026-12-10T06:47:01+00:00",
                    message_lookup=lookup.get)
                view = next(view for view in work_view.project(
                    self.messages(), SCHEMA, message_lookup=lookup.get)
                    if view["item"] == item["id"])
                self.assertEqual((view["rev"], view["status"]), (4, "open"))
                self.project.work_items.transition(
                    item["id"], expected_rev=2, status="open", actor="worker",
                    reason="Release store slot")

    @patch.object(work_view, "MAX_REVISIONS", 4)
    def test_retirement_is_one_terminal_completion_at_the_ceiling(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retire", title="Retire")
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        opened = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            status="open", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=opened["message"]["id"], expected_rev=3,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((view["rev"], view["status"]), (4, "doing"))
        earlier = {**view, "rev": 3}
        with self.assertRaisesRegex(convert_work.ConversionError, "exhausted"):
            work_writer.append_retirement(
                self.project.kernel_queues, SCHEMA, previous=earlier,
                previous_event_id=doing["message"]["id"], expected_rev=3,
                actor="worker", reason="Retire")
        retired = work_writer.append_retirement(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=4,
            actor="worker", reason=" Retire ",
            now="2036-01-02T00:00:00+00:00")
        final = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((final["rev"], final["status"], final["reason"]),
                         (4, "dropped", "Retire"))
        self.assertNotIn("holder", final)
        self.assertNotIn("wait", final)
        retry = work_writer.append_retirement(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=4,
            actor="worker", reason=" Retire ",
            now="2036-01-02T00:00:00+00:00")
        self.assertEqual(retry["message"], retired["message"])
        rows = work_view.terminal_rows(self.messages(), SCHEMA)
        self.assertEqual([(row["payload"]["item"], row["payload"]["rev"],
                           row["payload"]["status"]) for row in rows],
                         [(view["item"], 4, "dropped")])

    @patch.object(work_view, "MAX_REVISIONS", 4)
    def test_retirement_follows_a_doing_wait_overlay(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retire-wait", title="Retire wait")
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        opened = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            status="open", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=opened["message"]["id"], expected_rev=3,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        stale_view = dict(view)
        overlay = work_writer.append_wait(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=4,
            actor="worker",
            wait={"kind": "deadline", "at": "2036-01-01T00:00:00+00:00"})
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((view["rev"], view["status"]), (4, "doing"))
        self.assertIsNotNone(view["wait"])
        before = len(self.messages())
        with self.assertRaisesRegex(
                convert_work.ConversionError, "no longer the live tail"):
            work_writer.append_retirement(
                self.project.kernel_queues, SCHEMA, previous=stale_view,
                previous_event_id=doing["message"]["id"], expected_rev=4,
                actor="worker", reason="Retire wait")
        self.assertEqual(len(self.messages()), before)
        with self.assertRaisesRegex(convert_work.ConversionError, "replayed"):
            work_writer.append_retirement(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=4,
                actor="worker", reason="Retire wait")
        self.assertEqual(len(self.messages()), before)
        work_writer.append_retirement(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=overlay["message"]["id"], expected_rev=4,
            actor="worker", reason="Retire wait")
        final = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((final["rev"], final["status"], final["reason"]),
                         (4, "dropped", "Retire wait"))
        self.assertNotIn("holder", final)
        self.assertNotIn("wait", final)

    def test_transition_rejects_stale_wait_tail_without_append(self):
        _seed, doing, _overlay, view, _stale_view = self._doing_with_wait_overlay(
            "stale-tail", "Stale tail")
        before = [row["id"] for row in self.messages()]
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_transition(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                status="open", actor="worker", reason="Stale resume")
        self.assertEqual([row["id"] for row in self.messages()], before)
        current = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((current["rev"], current["status"]), (2, "doing"))
        self.assertIsNotNone(current.get("wait"))

    def test_stale_projection_cannot_skip_new_wait_overlay(self):
        _seed, doing, _overlay, _view, stale_view = self._doing_with_wait_overlay(
            "stale-projection", "Stale projection")
        before = [row["id"] for row in self.messages()]
        with self.assertRaisesRegex(
                convert_work.ConversionError, "no longer the live tail"):
            work_writer.append_transition(
                self.project.kernel_queues, SCHEMA, previous=stale_view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                status="open", actor="worker", reason="Stale projection")
        self.assertEqual([row["id"] for row in self.messages()], before)
        current = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((current["rev"], current["status"]), (2, "doing"))
        self.assertIsNotNone(current.get("wait"))

    def test_transition_from_wait_overlay_clears_and_replays(self):
        _seed, _doing, overlay, view, _stale_view = self._doing_with_wait_overlay(
            "overlay-tail", "Overlay tail")
        opened = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=overlay["message"]["id"], expected_rev=2,
            status="open", actor="worker", reason="Wait cleared")
        self.assertEqual(opened["message"]["refs"], [overlay["message"]["id"]])
        final = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((final["rev"], final["status"]), (3, "open"))
        self.assertIsNone(final.get("wait"))

    def test_exact_transition_retry_survives_a_tail_guard_race(self):
        _seed, _doing, overlay, view, _stale_view = self._doing_with_wait_overlay(
            "retry-race", "Retry race")
        store = self.project.kernel_queues
        append = store.append
        raced = False

        def append_with_competing_exact_write(queue, body, actor, **kwargs):
            nonlocal raced
            if not raced and "_expected_tail" in kwargs:
                raced = True
                unguarded = {key: value for key, value in kwargs.items()
                             if key not in ("_expected_tail", "_expected_ref")}
                append(queue, body, actor, **unguarded)
                raise work_writer.ExpectedReferenceUnavailable("tail advanced")
            return append(queue, body, actor, **kwargs)

        before = len(self.messages())
        with patch.object(store, "append", new=append_with_competing_exact_write):
            opened = work_writer.append_transition(
                store, SCHEMA, previous=view,
                previous_event_id=overlay["message"]["id"], expected_rev=2,
                status="open", actor="worker", reason="Wait cleared")
        self.assertTrue(raced)
        self.assertEqual(len(self.messages()), before + 1)
        self.assertEqual(opened["message"]["refs"], [overlay["message"]["id"]])
        final = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((final["rev"], final["status"]), (3, "open"))
        self.assertIsNone(final.get("wait"))

    def test_transition_from_blocked_inline_wait_still_replays(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blocked-tail", title="Blocked tail")
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="Start")
        view = work_view.project(self.messages(), SCHEMA)[0]
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for deadline",
            wait={"kind": "deadline", "at": "2036-01-01T00:00:00+00:00"})
        view = work_view.project(self.messages(), SCHEMA)[0]
        resumed = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            status="doing", actor="worker", reason="Resume after deadline")
        self.assertEqual(resumed["message"]["refs"], [blocked["message"]["id"]])
        final = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((final["rev"], final["status"]), (4, "doing"))
        self.assertIsNone(final.get("wait"))

    def test_transition_exact_retry_from_wait_overlay_is_idempotent(self):
        _seed, _doing, overlay, view, _stale_view = self._doing_with_wait_overlay(
            "retry-tail", "Retry tail")
        opened = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=overlay["message"]["id"], expected_rev=2,
            status="open", actor="worker", reason="Wait cleared")
        before = [row["id"] for row in self.messages()]
        retry = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=overlay["message"]["id"], expected_rev=2,
            status="open", actor="worker", reason="Wait cleared",
            now="2036-02-02T00:00:00+00:00")
        self.assertEqual(retry["message"], opened["message"])
        self.assertEqual([row["id"] for row in self.messages()], before)
        final = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((final["rev"], final["status"]), (3, "open"))
        self.assertIsNone(final.get("wait"))

    @patch.object(work_view, "MAX_REVISIONS", 5)
    def test_retirement_clears_a_blocked_wait_at_the_ceiling(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retire-blocked", title="Retire blocked")
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        opened = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            status="open", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=opened["message"]["id"], expected_rev=3,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=4,
            actor="worker", reason="Wait",
            wait={"kind": "deadline", "at": "2036-01-01T00:00:00+00:00"})
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((view["rev"], view["status"]), (5, "blocked"))
        self.assertIsNotNone(view["wait"])
        work_writer.append_retirement(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=blocked["message"]["id"], expected_rev=5,
            actor="worker", reason="Retire blocked")
        final = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual((final["rev"], final["status"], final["reason"]),
                         (5, "dropped", "Retire blocked"))
        self.assertNotIn("holder", final)
        self.assertNotIn("wait", final)

    def test_wait_honors_the_stored_canonical_byte_bound(self):
        observation = "x" * 4000
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="bounded-wait",
            title="Bounded wait")["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="bounded-wait", title="Bounded wait",
            now=waiter["created_at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        doing_view = work_view.project(self.messages(), SCHEMA)[0]
        accepted = work_writer.append_wait(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            wait={"kind": "outside_fact", "queue": "notices",
                  "observation": observation})
        self.assertLessEqual(len(convert_work.canonical(accepted["wait"])), 4096)

        before = len(self.messages())
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_wait(
                self.project.kernel_queues, SCHEMA, previous=doing_view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker",
                wait={"kind": "outside_fact", "queue": "notices",
                      "observation": "x" * 5000})
        self.assertEqual(len(self.messages()), before)
        self.project.work_items.transition(
            waiter["id"], expected_rev=2, status="open", actor="worker",
            reason="Release store slot")

        other = self.project.work_items.create(
            actor="worker", idempotency_key="bounded-blocked",
            title="Bounded blocked")["record"]["work_item"]
        self.project.work_items.transition(
            other["id"], expected_rev=1, status="doing", actor="worker")
        other_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="bounded-blocked", title="Bounded blocked",
            now=other["created_at"])
        other_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == other["id"])
        other_doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=other_view,
            previous_event_id=other_seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        other_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == other["id"])
        before = len(self.messages())
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=other_view,
                previous_event_id=other_doing["message"]["id"], expected_rev=2,
                actor="worker", reason="Wait for release",
                wait={"kind": "outside_fact", "queue": "notices",
                      "observation": "x" * 5000})
        self.assertEqual(len(self.messages()), before)

    def test_outside_fact_resolution_binds_its_notice(self):
        observation = "Release installed"
        notice = self.project.kernel_queues.append(
            "notices", {"body": observation}, "host")
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="outside-resolution",
            title="Outside resolution")["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="outside-resolution", title="Outside resolution",
            now=waiter["created_at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for release",
            wait={"kind": "outside_fact", "queue": "notices",
                  "observation": observation})
        evidence = {"queue": "notices", "message_id": notice["id"]}
        blocked_view = work_view.project(self.messages(), SCHEMA)[0]
        lookup = {notice["id"]: notice}.get
        resolved = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=blocked_view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            actor="worker", evidence=evidence,
            message_lookup=lookup)
        view = work_view.project(self.messages(), SCHEMA,
                                 message_lookup=lookup)[0]
        self.assertEqual((view["rev"], view["status"], view.get("wait")),
                         (4, "open", None))
        self.assertEqual(view["wait_resolution"]["evidence"], evidence)
        self.assertEqual(resolved["message"]["refs"],
                         [blocked["message"]["id"], notice["id"]])
        retry = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=blocked_view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            actor="worker", evidence=evidence,
            now="2036-01-02T00:00:00+00:00",
            message_lookup=lookup)
        self.assertEqual(retry["message"], resolved["message"])
        self.assertEqual(retry["record"], resolved["record"])

        for evidence in ({"queue": "notices", "message_id": "bad"},
                         {"queue": "questions", "message_id": notice["id"]}):
            with self.subTest(evidence=evidence), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_resolution(
                    self.project.kernel_queues, SCHEMA, previous=blocked_view,
                    previous_event_id=blocked["message"]["id"], expected_rev=3,
                    actor="worker", evidence=evidence)

    def test_outside_fact_resolution_validates_trusted_fact_before_append(self):
        observation = "Release installed trusted"
        notice = self.project.kernel_queues.append(
            "notices", {"body": observation}, "host")
        other = self.project.kernel_queues.append(
            "notices", {"body": "Other text"}, "host")
        delayed = self.project.kernel_queues.append(
            "notices", {"body": observation}, "host",
            deliver_at="2099-01-01T00:00:00+00:00")
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="outside-trusted-fact",
            title="Outside trusted fact")["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="outside-trusted-fact", title="Outside trusted fact",
            now=waiter["created_at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for release",
            wait={"kind": "outside_fact", "queue": "notices",
                  "observation": observation})
        blocked_view = work_view.project(self.messages(), SCHEMA)[0]
        good = {"queue": "notices", "message_id": notice["id"]}
        good_lookup = {notice["id"]: notice,
                       other["id"]: other,
                       delayed["id"]: delayed}.get
        before = len(self.messages())
        common = dict(previous=blocked_view,
                      previous_event_id=blocked["message"]["id"],
                      expected_rev=3, actor="worker")
        with self.assertRaisesRegex(
                convert_work.ConversionError, "fact source is unavailable"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common, evidence=good)
        self.assertEqual(len(self.messages()), before)
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common,
                evidence={"queue": "notices", "message_id": "c" * 32},
                message_lookup={}.get)
        self.assertEqual(len(self.messages()), before)
        with self.assertRaisesRegex(
                convert_work.ConversionError, "does not match the wait"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common,
                evidence={"queue": "notices", "message_id": other["id"]},
                message_lookup=good_lookup)
        self.assertEqual(len(self.messages()), before)
        fake = dict(notice, queue="questions")
        with self.assertRaisesRegex(
                convert_work.ConversionError, "does not match the wait"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common, evidence=good,
                message_lookup={notice["id"]: fake}.get)
        self.assertEqual(len(self.messages()), before)
        forged = {**blocked_view, "wait": {**blocked_view["wait"],
                                           "observation": "Forged observation"}}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "exact current wait event"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, previous=forged,
                previous_event_id=blocked["message"]["id"],
                expected_rev=3, actor="worker", evidence=good,
                message_lookup=good_lookup)
        self.assertEqual(len(self.messages()), before)
        tampered_wait = dict(blocked["message"], refs=[seed["message"]["id"]])
        with self.assertRaisesRegex(
                convert_work.ConversionError, "exact current wait event"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common, evidence=good,
                message_lookup=good_lookup,
                wait_event_lookup={blocked["message"]["id"]: tampered_wait}.get)
        self.assertEqual(len(self.messages()), before)
        with self.assertRaisesRegex(
                convert_work.ConversionError, "not available before"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common,
                evidence={"queue": "notices", "message_id": delayed["id"]},
                message_lookup=good_lookup,
                now="2026-12-10T06:46:01+00:00")
        self.assertEqual(len(self.messages()), before)
        resolved = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, **common, evidence=good,
            message_lookup=good_lookup)
        self.assertEqual(resolved["message"]["refs"],
                         [blocked["message"]["id"], notice["id"]])
        view = work_view.project(
            self.messages(), SCHEMA,
            message_lookup={notice["id"]: notice}.get)[0]
        self.assertEqual((view["rev"], view["status"]), (4, "open"))
        self.assertEqual(view["wait_resolution"]["evidence"], good)
        retry = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, **common, evidence=good,
            message_lookup=good_lookup, now="2036-01-02T00:00:00+00:00")
        self.assertEqual(retry["message"], resolved["message"])
        self.assertEqual(retry["record"], resolved["record"])

    def test_receipt_resolution_validates_trusted_result_before_append(self):
        observed_at = "2026-12-10T06:46:00+00:00"
        resolved_at = "2026-12-10T06:46:01+00:00"
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="receipt-trusted-result",
            title="Receipt trusted result")["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="receipt-trusted-result",
            title="Receipt trusted result", now=waiter["created_at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        wait = {"kind": "ci", "publication_id": "a" * 64,
                "branch": "mizu", "sha": "b" * 40, "checks": ["unit"]}
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for receipt CI", wait=wait)
        detail = {"kind": "ci", "conclusion": "success", "checks": []}
        result = work_wait_results.build_result(
            "ci", blocked["message"], holder="role:worker",
            observed_at=observed_at, detail=detail)
        result_row = self.project.kernel_queues.append(
            "work_wait_results", result["body"], "host",
            refs=result["refs"], id=result["id"], now=observed_at)
        good = {"result_id": result["id"], "observed_at": observed_at,
                "detail": detail}
        good_lookup = {result_row["id"]: result_row}.get
        blocked_view = work_view.project(self.messages(), SCHEMA)[0]
        before = len(self.messages())
        common = dict(previous=blocked_view,
                      previous_event_id=blocked["message"]["id"],
                      expected_rev=3, actor="worker")
        with self.assertRaisesRegex(
                convert_work.ConversionError, "fact source is unavailable"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common, evidence=good)
        self.assertEqual(len(self.messages()), before)
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common,
                evidence={"result_id": "c" * 32,
                          "observed_at": observed_at, "detail": detail},
                message_lookup={}.get)
        self.assertEqual(len(self.messages()), before)
        forged_detail = {"kind": "ci", "conclusion": "failure", "checks": []}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "invalid wait-result resolution"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common,
                evidence={"result_id": result["id"],
                          "observed_at": observed_at,
                          "detail": forged_detail},
                message_lookup=good_lookup)
        self.assertEqual(len(self.messages()), before)
        tampered = dict(result_row, refs=[])
        with self.assertRaisesRegex(
                convert_work.ConversionError, "invalid wait-result resolution"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, **common, evidence=good,
                message_lookup={result_row["id"]: tampered}.get)
        self.assertEqual(len(self.messages()), before)
        forged_wait = dict(wait, sha="c" * 40)
        forged = {**blocked_view, "wait": forged_wait}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "exact current wait event"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, previous=forged,
                previous_event_id=blocked["message"]["id"],
                expected_rev=3, actor="worker", evidence=good,
                message_lookup=good_lookup)
        self.assertEqual(len(self.messages()), before)
        resolved = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, **common, evidence=good,
            message_lookup=good_lookup, now=resolved_at)
        self.assertEqual(resolved["message"]["refs"],
                         [blocked["message"]["id"], result["id"]])
        view = work_view.project(
            self.messages(), SCHEMA, message_lookup=good_lookup)[0]
        self.assertEqual((view["rev"], view["status"]), (4, "open"))
        self.assertEqual(view["wait_resolution"]["evidence"], good)
        retry = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, **common, evidence=good,
            message_lookup=good_lookup, now="2036-01-02T00:00:00+00:00")
        self.assertEqual(retry["message"], resolved["message"])
        self.assertEqual(retry["record"], resolved["record"])

    def test_wait_resolution_refuses_invalid_requests_before_append(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="resolve-invalid", title="Resolve invalid")
        open_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=open_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        target_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="resolve-invalid-target",
            title="Resolve invalid target")
        target = target_seed["item"]["id"]
        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": target}}
        view = next(view for view in work_view.project(self.messages(), SCHEMA)
                    if view["item"] == seed["item"]["id"])
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait", wait=wait,
            object_wait_query=self.object_wait_query,
            object_wait_chain_limit=8)
        blocked_view = next(view for view in work_view.project(self.messages(), SCHEMA)
                            if view["item"] == seed["item"]["id"])
        good = {"event": target, "digest": "a" * 64, "rev": 2, "state": "dropped"}
        before = len(self.messages())
        common = dict(previous=blocked_view, previous_event_id=blocked["message"]["id"],
                      expected_rev=3, actor="worker")
        with self.assertRaisesRegex(convert_work.ConversionError, "blocked item"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, previous=open_view,
                previous_event_id=seed["message"]["id"], expected_rev=1,
                actor="worker", evidence=good)
        with self.assertRaisesRegex(convert_work.ConversionError, "current holder"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA,
                previous={**blocked_view, "holder": "role:reviewer"},
                previous_event_id=blocked["message"]["id"], expected_rev=3,
                actor="worker", evidence=good)
        with self.assertRaisesRegex(convert_work.ConversionError, "only code-change"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA,
                previous={**blocked_view,
                          "wait": {"kind": "deadline", "at": "2036-01-01T00:00:00+00:00"}},
                previous_event_id=blocked["message"]["id"], expected_rev=3,
                actor="worker", evidence=good)
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA,
                previous={**blocked_view, "wait": {**wait, "extra": 1}},
                previous_event_id=blocked["message"]["id"], expected_rev=3,
                actor="worker", evidence=good)
        for evidence in ({}, {**good, "digest": "bad"},
                         {**good, "extra": 1}, {**good, "event": "wi_" + "b" * 32}):
            with self.subTest(evidence=evidence), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_resolution(
                    self.project.kernel_queues, SCHEMA, **common, evidence=evidence)
        self.assertEqual(len(self.messages()), before)

    def test_object_waits_refuse_their_own_item(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="self-object-wait", title="Self object wait")
        open_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=open_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = work_view.project(self.messages(), SCHEMA)[0]
        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": view["item"]}}
        before = len(self.messages())
        with self.assertRaisesRegex(convert_work.ConversionError, "own item"):
            work_writer.append_wait(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker", wait=wait)
        with self.assertRaisesRegex(convert_work.ConversionError, "own item"):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker", reason="Wait", wait=wait)
        self.assertEqual(len(self.messages()), before)

    def test_object_wait_exact_retry_ignores_changed_target_history(self):
        target_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retry-target", title="Retry target")
        target_id = target_seed["item"]["id"]
        waiter_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retry-waiter", title="Retry waiter")
        waiter_id = waiter_seed["item"]["id"]
        waiter_open = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter_id)
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=waiter_open,
            previous_event_id=waiter_seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        waiter_doing = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter_id)
        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": target_id}}
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=waiter_doing,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for target", wait=wait,
            object_wait_query=self.object_wait_query,
            object_wait_chain_limit=8)
        self.project.kernel_queues.remove(target_seed["message"]["id"], "host")
        retry = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=waiter_doing,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for target", wait=wait,
            now="2036-01-01T00:00:00+00:00")
        self.assertEqual(retry["message"], blocked["message"])
        self.assertEqual(retry["record"], blocked["record"])

    def test_object_waits_require_trusted_history_query(self):
        target_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="history-query-target",
            title="History query target")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="history-query-waiter",
            title="History query waiter")
        waiter_id = seed["item"]["id"]
        open_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter_id)
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=open_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter_id)
        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item",
                            "id": target_seed["item"]["id"]}}
        before = len(self.messages())
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "trusted target-history query and chain limit"):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker", reason="Wait", wait=wait)
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "trusted target-history query and chain limit"):
            work_writer.append_wait(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker", wait=wait,
                object_wait_query=self.object_wait_query)
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "trusted target-history query and chain limit"):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker", reason="Wait", wait=wait,
                object_wait_query=self.object_wait_query,
                object_wait_chain_limit=0)
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "trusted target-history query and chain limit"):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker", reason="Wait", wait=wait,
                object_wait_query=self.object_wait_query,
                object_wait_chain_limit="8")
        self.assertEqual(len(self.messages()), before)

    def test_object_waits_refuse_missing_target(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="missing-target-waiter",
            title="Missing target waiter")
        waiter_id = seed["item"]["id"]
        open_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter_id)
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=open_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter_id)
        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": "wi_" + "f" * 32}}
        before = len(self.messages())
        with self.assertRaisesRegex(
                convert_work.ConversionError, "object wait target missing"):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker", reason="Wait", wait=wait,
                object_wait_query=self.object_wait_query,
                object_wait_chain_limit=8)
        with self.assertRaisesRegex(
                convert_work.ConversionError, "object wait target missing"):
            work_writer.append_wait(
                self.project.kernel_queues, SCHEMA, previous=view,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="worker", wait=wait,
                object_wait_query=self.object_wait_query,
                object_wait_chain_limit=8)
        self.assertEqual(len(self.messages()), before)

    def test_object_waits_refuse_blocked_cycle(self):
        a_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="cycle-a", title="Cycle A")
        b_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="cycle-b", title="Cycle B")
        a_id = a_seed["item"]["id"]
        b_id = b_seed["item"]["id"]
        a_open = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == a_id)
        a_doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=a_open,
            previous_event_id=a_seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        b_open = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == b_id)
        b_doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=b_open,
            previous_event_id=b_seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        a_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == a_id)
        a_blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=a_view,
            previous_event_id=a_doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for B",
            wait={"kind": "object_resolved",
                  "subject": {"type": "work_item", "id": b_id}},
            object_wait_query=self.object_wait_query,
            object_wait_chain_limit=8)
        self.assertEqual(a_blocked["wait"]["subject"]["id"], b_id)
        b_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == b_id)
        before = len(self.messages())
        with self.assertRaisesRegex(
                convert_work.ConversionError, "object wait cycle"):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=b_view,
                previous_event_id=b_doing["message"]["id"], expected_rev=2,
                actor="worker", reason="Wait for A",
                wait={"kind": "object_resolved",
                      "subject": {"type": "work_item", "id": a_id}},
                object_wait_query=self.object_wait_query,
                object_wait_chain_limit=8)
        self.assertEqual(len(self.messages()), before)

    def test_inline_object_resolution_replays_from_queue_evidence(self):
        target = self.project.work_items.create(
            actor="worker", idempotency_key="resolve-target",
            title="Resolve target",
        )["record"]["work_item"]
        target_dropped = self.project.work_items.transition(
            target["id"], expected_rev=1, status="dropped",
            actor="worker", reason="Target closed")
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="resolve-waiter",
            title="Resolve waiter", description="Resolve description",
            scope="Resolve scope",
        )["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": target["id"]}}
        self.project.work_items.transition(
            waiter["id"], expected_rev=2, status="blocked", actor="worker",
            reason="Wait for target", wait=wait)

        target_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="resolve-target", title="Resolve target",
            now=target["created_at"])
        target_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == target["id"])
        work_writer.append_drop(
            self.project.kernel_queues, SCHEMA, previous=target_view,
            previous_event_id=target_seed["message"]["id"], expected_rev=1,
            actor="worker", reason="Target closed",
            now=target_dropped["updated_at"])
        waiter_seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="resolve-waiter", title="Resolve waiter",
            description="Resolve description", scope="Resolve scope",
            now=waiter["created_at"])
        waiter_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter["id"])
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=waiter_view,
            previous_event_id=waiter_seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="Start")
        waiter_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter["id"])
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=waiter_view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for target", wait=wait,
            object_wait_query=self.object_wait_query,
            object_wait_chain_limit=8)
        blocked_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter["id"])
        target_view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == target["id"])
        evidence = {"event": target["id"],
                    "digest": work_view.terminal_digest_of(target_view),
                    "rev": 2, "state": "dropped"}
        resolved = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=blocked_view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            actor="worker", evidence=evidence,
            now="2036-01-01T00:00:00+00:00")
        view = next(view for view in work_view.project(
            self.messages(), SCHEMA) if view["item"] == waiter["id"])
        self.assertEqual((view["rev"], view["status"], view.get("wait")),
                         (4, "open", None))
        self.assertEqual(view["wait_resolution"]["evidence"], evidence)
        self.assertEqual(view["wait_resolution"]["wait_rev"], 3)
        self.assertEqual(resolved["message"]["refs"], [blocked["message"]["id"]])
        self.assertEqual(resolved["message"]["author"], "role:worker")
        self.assertEqual(resolved["record"]["holder"], "worker")
        self.assertEqual(resolved["record"]["wait_resolution"]["evidence"], evidence)
        retry = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=blocked_view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            actor="worker", evidence=evidence,
            now="2036-01-02T00:00:00+00:00")
        self.assertEqual(retry["message"], resolved["message"])
        self.assertEqual(retry["record"], resolved["record"])

    def test_inline_code_change_resolution_replays_with_snapshot_facts(self):
        snapshot = self.make_snapshot("resolution-baseline")
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="code-resolve", title="Code resolve",
        )["record"]["work_item"]
        self.project.work_items.transition(
            waiter["id"], expected_rev=1, status="doing", actor="worker")
        self.project.work_items.transition(
            waiter["id"], expected_rev=2, status="blocked", actor="worker",
            reason="Wait for code", wait={"kind": "code_change"})

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="code-resolve", title="Code resolve",
            now=waiter["created_at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="Start")
        view = work_view.project(self.messages(), SCHEMA)[0]
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="Wait for code",
            wait={"kind": "code_change", "digest": snapshot["code_digest"]})
        view = work_view.project(self.messages(), SCHEMA)[0]
        blocked_view = view
        with self.assertRaisesRegex(convert_work.ConversionError,
                                    "changed snapshot evidence"):
            work_writer.append_resolution(
                self.project.kernel_queues, SCHEMA, previous=blocked_view,
                previous_event_id=blocked["message"]["id"], expected_rev=3,
                actor="worker",
                evidence={"snapshot_id": snapshot["id"],
                          "code_digest": snapshot["code_digest"]})
        evidence = {"snapshot_id": snapshot["id"], "code_digest": "b" * 64}
        resolved = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            actor="worker", evidence=evidence)
        lookup = lambda key: ({"id": snapshot["id"], "code_digest": "b" * 64}
                              if key == snapshot["id"] else None)
        view = work_view.project(self.messages(), SCHEMA,
                                 snapshot_lookup=lookup)[0]
        self.assertEqual((view["rev"], view["status"], view.get("wait")),
                         (4, "open", None))
        self.assertEqual(view["wait_resolution"]["evidence"], evidence)
        self.assertEqual(view["wait_resolution"]["wait_rev"], 3)
        retry = work_writer.append_resolution(
            self.project.kernel_queues, SCHEMA, previous=blocked_view,
            previous_event_id=blocked["message"]["id"], expected_rev=3,
            actor="worker", evidence=evidence,
            now="2036-01-01T00:00:00+00:00")
        self.assertEqual(retry["message"], resolved["message"])
        self.assertEqual(retry["record"], resolved["record"])

    def test_nonterminal_transitions_preserve_delivery_binding(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="delivery-carry",
            title="Delivery carry", description="Delivery carry description",
            scope="Delivery carry scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("delivery-carry-run")
        stored_binding = bind_delivery(self.project, stored_seed["id"],
                                       snapshot["id"], expected_rev=2)

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="delivery-carry", title="Delivery carry",
            description="Delivery carry description",
            scope="Delivery carry scope", now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", now=stored_doing["updated_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": snapshot["id"],
                      "code_digest": snapshot["code_digest"]},
            now=stored_binding["updated_at"],
            snapshot_lookup=self.snapshot_lookup)

        lookup = lambda key: ({"id": snapshot["id"], "code_digest": snapshot["code_digest"]}
                              if key == snapshot["id"] else None)
        stored_open = self.project.work_items.transition(
            stored_seed["id"], expected_rev=3, status="open",
            actor="worker", reason="Release held work")
        previous = work_view.project(self.messages(), SCHEMA,
                                     snapshot_lookup=lookup)[0]
        opened = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=binding["message"]["id"], expected_rev=3,
            status="open", actor="worker", reason="Release held work",
            now=stored_open["updated_at"])
        expected = next(message["body"] for message in convert_work.chain_plan(
            self.project.root, stored_seed["id"], SCHEMA)[1]
            if message["body"]["kind"] == "transition"
            and message["body"]["rev"] == 4)
        self.assertEqual(opened["message"]["body"], expected)

        stored_resume = self.project.work_items.transition(
            stored_seed["id"], expected_rev=4, status="doing", actor="worker",
            reason="Resume held work")
        previous = work_view.project(self.messages(), SCHEMA,
                                     snapshot_lookup=lookup)[0]
        resumed = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=opened["message"]["id"], expected_rev=4,
            status="doing", actor="worker", reason="Resume held work",
            now=stored_resume["updated_at"])
        expected = next(message["body"] for message in convert_work.chain_plan(
            self.project.root, stored_seed["id"], SCHEMA)[1]
            if message["body"]["kind"] == "transition"
            and message["body"]["rev"] == 5)
        self.assertEqual(resumed["message"]["body"], expected)

        deadline = "2036-01-01T00:00:00+00:00"
        stored_blocked = self.project.work_items.transition(
            stored_seed["id"], expected_rev=5, status="blocked",
            actor="worker", reason="Blocked held work",
            wait={"kind": "deadline", "at": deadline})
        previous = work_view.project(self.messages(), SCHEMA,
                                     snapshot_lookup=lookup)[0]
        blocked = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=resumed["message"]["id"], expected_rev=5,
            actor="worker", reason="Blocked held work",
            wait={"kind": "deadline", "at": deadline},
            now=stored_blocked["updated_at"])
        _, messages = convert_work.chain_plan(
            self.project.root, stored_seed["id"], SCHEMA)
        expected = next(message["body"] for message in messages
                        if message["body"]["kind"] == "transition"
                        and message["body"]["rev"] == 6)
        expected_wait = next(message["body"] for message in messages
                             if message["body"]["kind"] == "wait"
                             and message["body"]["rev"] == 6)
        body = dict(blocked["message"]["body"])
        self.assertEqual(body.pop("wait"), expected_wait["body"])
        self.assertEqual(body, expected)

        view = work_view.project(self.messages(), SCHEMA,
                                 snapshot_lookup=lookup)[0]
        self.assertEqual((view["rev"], view["status"]), (6, "blocked"))
        self.assertEqual(json.loads(view["delivery"]), stored_binding["delivery"])

    def test_delivery_binding_refuses_invalid_requests_before_append(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="binding-invalid", title="Binding invalid",
            description="Binding invalid",
        )["record"]["work_item"]
        self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("binding-invalid-run")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="binding-invalid", title="Binding invalid",
            description="Binding invalid", now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = len(self.messages())
        common = dict(previous=previous, previous_event_id=doing["message"]["id"],
                      expected_rev=2)
        with self.assertRaisesRegex(convert_work.ConversionError, "current holder"):
            work_writer.append_binding(
                self.project.kernel_queues, SCHEMA, actor="reviewer",
                snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
                **common)
        with self.assertRaisesRegex(convert_work.ConversionError, "projection is invalid"):
            work_writer.append_binding(
                self.project.kernel_queues, SCHEMA, actor="worker",
                snapshot={"id": "bad", "code_digest": snapshot["code_digest"]},
                **common)
        self.assertEqual(len(self.messages()), before)

        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            snapshot_lookup=self.snapshot_lookup,
            **common)
        previous = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lambda key: (
            {"id": snapshot["id"], "code_digest": snapshot["code_digest"]}
            if key == snapshot["id"] else None))[0]
        before = len(self.messages())
        with self.assertRaisesRegex(convert_work.ConversionError,
                                    "already has a delivery binding"):
            work_writer.append_binding(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=binding["message"]["id"], expected_rev=3,
                actor="worker",
                snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]})
        self.assertEqual(len(self.messages()), before)

    def test_inline_completion_attestation_matches_store_and_replays(self):
        self.configure_holder_attestation()
        evidence = {"statement": "Checked inline completion", "attachment": {"n": 1}}
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="complete-att", title="Complete att",
            description="Complete att description", scope="Complete scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        stored_done = self.project.work_items.transition(
            stored_seed["id"], expected_rev=2, status="done", actor="worker",
            evidence=evidence)
        self.assertEqual(stored_done["completion_policy"], HOLDER_ATTESTATION)

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="complete-att", title="Complete att",
            description="Complete att description", scope="Complete scope",
            now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", now=stored_doing["updated_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        done = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", evidence=evidence, now=stored_done["updated_at"])

        expected_transition = convert_work.chain_body(
            stored_done, stored_seed["id"], 3, "transition", SCHEMA,
            previous=stored_doing, status="done")
        expected_completion = convert_work.chain_body(
            stored_done, stored_seed["id"], 3, "completion", SCHEMA,
            previous=stored_doing, status="done")
        expected_body = {**expected_transition,
                         "proof": expected_completion["proof"],
                         "proof_bundle": expected_completion["proof_bundle"]}
        self.assertEqual(done["message"]["body"], expected_body)
        self.assertEqual(done["message"]["author"], "role:worker")
        self.assertEqual(done["message"]["refs"], [doing["message"]["id"]])
        self.assertEqual(done["proof"], expected_completion["proof"])
        self.assertEqual(len(self.messages()), 3)

        rows = self.messages()
        view = work_view.project(rows, SCHEMA)[0]
        self.assertEqual((view["kind"], view["status"], view["rev"]),
                         ("completion", "done", 3))
        self.assertEqual(view["proof"], done["proof"])
        self.assertEqual(json.loads(view["proof_bundle"])["completion_evidence"],
                         evidence)
        self.assertFalse(any(row["body"]["kind"] == "completion" for row in rows))

        retry = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", evidence=evidence,
            now="2036-01-01T00:00:00+00:00")
        self.assertEqual(retry["message"], done["message"])
        self.assertEqual(retry["record"], done["record"])

    def test_inline_completion_verified_snapshot_matches_store_and_replays(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="complete-snap", title="Complete snap",
            description="Complete snap description", scope="Complete scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot(
            "complete-run",
            extra_verification={"dependencies": {"unchanged": True, "checks": [True]}})
        stored_binding = bind_delivery(self.project, stored_seed["id"],
                                       snapshot["id"], expected_rev=2)
        stored_done = self.project.work_items.transition(
            stored_seed["id"], expected_rev=3, status="done", actor="worker",
            reason="Finished", snapshot_id=snapshot["id"])
        self.assertIsNone(stored_done["completion_evidence"])

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="complete-snap", title="Complete snap",
            description="Complete snap description", scope="Complete scope",
            now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            now=stored_binding["updated_at"],
            snapshot_lookup=self.snapshot_lookup)
        previous = work_view.project(
            self.messages(), SCHEMA,
            snapshot_lookup=lambda key: ({"id": snapshot["id"],
                                          "code_digest": snapshot["code_digest"]}
                                         if key == snapshot["id"] else None))[0]
        before = len(self.messages())
        common = dict(
            previous=previous, previous_event_id=binding["message"]["id"],
            expected_rev=3, actor="worker", reason="Finished",
            now=stored_done["updated_at"],
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"],
                      "verification": stored_done["verification"]})
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "verified completion requires a trusted snapshot lookup"):
            work_writer.append_completion(self.project.kernel_queues, SCHEMA, **common)
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "verified completion snapshot is missing"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                snapshot_lookup=lambda key: None, **common)
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "verified completion snapshot binding mismatch"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                snapshot_lookup=lambda key: {"id": snapshot["id"],
                                             "code_digest": "b" * 64},
                **common)
        self.assertEqual(len(self.messages()), before)
        changed = {**common, "snapshot": {
            "id": snapshot["id"], "code_digest": snapshot["code_digest"],
            "verification": {**stored_done["verification"], "run": "other-run"}}}
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "verified completion snapshot verification mismatch"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                snapshot_lookup=self.snapshot_lookup, **changed)
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "verified completion snapshot verification mismatch"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                snapshot_lookup=lambda key: {"id": snapshot["id"],
                                             "code_digest": snapshot["code_digest"]},
                **common)
        boolean_confusion = json.loads(json.dumps(stored_done["verification"]))
        boolean_confusion["dependencies"]["checks"][0] = 1
        changed = {**common, "snapshot": {
            **common["snapshot"], "verification": boolean_confusion}}
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "verified completion snapshot verification mismatch"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                snapshot_lookup=self.snapshot_lookup, **changed)
        self.assertEqual(len(self.messages()), before)
        done = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA,
            snapshot_lookup=self.snapshot_lookup, **common)

        expected_transition = convert_work.chain_body(
            stored_done, stored_seed["id"], 4, "transition", SCHEMA,
            previous=stored_binding, status="done", reason="Finished")
        expected_completion = convert_work.chain_body(
            stored_done, stored_seed["id"], 4, "completion", SCHEMA,
            previous=stored_binding, status="done", reason="Finished")
        expected_body = {**expected_transition,
                         "proof": expected_completion["proof"],
                         "proof_bundle": expected_completion["proof_bundle"]}
        self.assertEqual(done["message"]["body"], expected_body)
        self.assertEqual(len(self.messages()), 4)

        lookup = lambda key: ({"id": snapshot["id"], "code_digest": snapshot["code_digest"]}
                              if key == snapshot["id"] else None)
        view = work_view.project(self.messages(), SCHEMA, snapshot_lookup=lookup)[0]
        self.assertEqual((view["kind"], view["status"], view["rev"]),
                         ("completion", "done", 4))
        self.assertEqual(view["snapshot"], snapshot["id"])
        self.assertIn("proof_bundle", view)
        self.assertFalse(any(row["body"]["kind"] == "completion" for row in self.messages()))

        (self.project.snapshots.root / "snapshots" / (snapshot["id"] + ".json")).unlink()
        retry = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=binding["message"]["id"], expected_rev=3,
            actor="worker", reason="Finished",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"],
                      "verification": stored_done["verification"]},
            now="2036-01-01T00:00:00+00:00")
        self.assertEqual(retry["message"], done["message"])
        self.assertEqual(retry["record"], done["record"])

    def _retained_scope(self):
        return {
            "commands": ["echo hi"],
            "execution": "a" * 64,
            "environment": "b" * 64,
            "image": "sha256:" + "c" * 64,
        }

    def _retained_receipt(self, code_digest, scope, *, schema=1, extra_scope=None,
                          publication_id=None, evidence_sha="c" * 40):
        import hashlib
        scope = dict(scope)
        if extra_scope:
            scope.update(extra_scope)
        if schema == 1:
            receipt = {
                "schema": 1,
                "code_digest": code_digest,
                "scope": scope,
                "producer": {"kind": "verify", "id": "d" * 32, "run": "d" * 32},
                "passed": True,
                "commands": [{"id": "e" * 32, "exit_code": 0, "reason": "exited"}],
            }
        else:
            policy = scope["ci"]["policy"]
            evidence = {
                "schema": 1,
                "repository": policy["repository"],
                "workflow": policy["workflow"],
                "workflow_digest": policy["workflow_digest"],
                "sha": evidence_sha,
                "code_digest": code_digest,
                "run": "123",
                "attempt": 1,
                "current_attempt": True,
                "complete": True,
                "checks": [
                    {**check, "check_id": str(456 + index),
                     "conclusion": "success"}
                    for index, check in enumerate(policy["checks"])
                ],
            }
            receipt = {
                "schema": 2,
                "code_digest": code_digest,
                "scope": scope,
                "publication_id": publication_id if publication_id is not None else "f" * 64,
                "passed": True,
                "evidence": evidence,
            }
        receipt_id = hashlib.sha256(convert_work.canonical(receipt)).hexdigest()
        return receipt, receipt_id

    def _authoritative_lookup(self):
        from mizu import acceptance
        return lambda key: acceptance.get(self.project.root, key)

    def _retained_ci_scope(self, snapshot_id):
        import hashlib
        local = self._retained_scope()
        local_digest = hashlib.sha256(convert_work.canonical(local)).hexdigest()
        policy = {
            "schema": 1,
            "version": "v1",
            "repository": "org/repo",
            "workflow": "ci.yml",
            "workflow_digest": "d" * 64,
            "acceptance_scope": local_digest,
            "checks": [{
                "check": "test",
                "commands": [0],
                "coverage": ["src"],
                "environment": {"FOO": "bar"},
            }],
        }
        return {**local, "ci": {
            "policy": policy, "adapter": "e" * 64, "snapshot_id": snapshot_id}}

    def test_completion_retained_acceptance_valid_and_proof_bundle(self):
        import hashlib
        import json
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="complete-retained",
            title="Complete retained", description="Complete retained description",
            scope="Retained scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("retained-run")
        stored_binding = bind_delivery(self.project, stored_seed["id"],
                                       snapshot["id"], expected_rev=2)

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="complete-retained", title="Complete retained",
            description="Complete retained description", scope="Retained scope",
            now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", now=stored_doing["updated_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            now=stored_binding["updated_at"],
            snapshot_lookup=self.snapshot_lookup)
        previous = work_view.project(
            self.messages(), SCHEMA,
            snapshot_lookup=lambda key: ({"id": snapshot["id"],
                                          "code_digest": snapshot["code_digest"]}
                                         if key == snapshot["id"] else None))[0]

        scope = self._retained_scope()
        receipt, receipt_id = self._retained_receipt(snapshot["code_digest"], scope)
        from mizu import acceptance
        # Retain durably so the authoritative reader validates identity,
        # schema, scope and producer evidence.
        self.assertEqual(acceptance._retain(self.project.root, receipt), receipt_id)
        verification = {"source": "retained_acceptance", "receipt_id": receipt_id,
                        "passed": True, "code_digest": snapshot["code_digest"]}
        expected_scope = hashlib.sha256(
            convert_work.canonical(scope)).hexdigest()
        expected_delivery_scope = hashlib.sha256(
            convert_work.canonical("Retained scope")).hexdigest()
        lookup = self._authoritative_lookup()
        before = len(self.messages())
        done = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=binding["message"]["id"], expected_rev=3,
            actor="worker", reason="Finished", now=stored_binding["updated_at"],
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"],
                      "verification": verification},
            snapshot_lookup=self.snapshot_lookup,
            acceptance_lookup=lookup)
        self.assertEqual(len(self.messages()), before + 1)
        # The writer persists the canonical acceptance-scope digest as
        # verification_scope and keeps the delivery scope_digest separate.
        self.assertEqual(done["record"]["verification_scope"], expected_scope)
        self.assertEqual(done["record"]["verification"], verification)
        self.assertEqual(done["record"]["delivery"]["scope_digest"],
                         expected_delivery_scope)
        self.assertNotEqual(done["record"]["verification_scope"],
                            done["record"]["delivery"]["scope_digest"])
        bundle = json.loads(done["message"]["body"]["proof_bundle"])
        self.assertEqual(bundle["verification_scope"], expected_scope)
        self.assertEqual(bundle["verification"], verification)
        self.assertEqual(bundle["delivery"], done["record"]["delivery"])
        self.assertEqual(bundle["delivery"]["scope_digest"], expected_delivery_scope)
        self.assertEqual(done["message"]["author"], "role:worker")
        self.assertEqual(done["message"]["refs"], [binding["message"]["id"]])
        self.assertFalse(any(row["body"]["kind"] == "completion" for row in self.messages()))

        def unavailable(_):
            raise OSError("retained evidence is unavailable")

        retry = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=binding["message"]["id"], expected_rev=3,
            actor="worker", reason="Finished",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"],
                      "verification": verification},
            now="2036-01-01T00:00:00+00:00",
            snapshot_lookup=unavailable,
            acceptance_lookup=unavailable)
        self.assertEqual(retry["message"], done["message"])
        self.assertEqual(retry["record"], done["record"])

        # The committed candidate is only a retry receipt for the exact event;
        # changed input reaches queue.append and is refused without evidence IO.
        with self.assertRaises(Denied):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=binding["message"]["id"], expected_rev=3,
                actor="worker", reason="Changed",
                snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"],
                          "verification": verification},
                snapshot_lookup=unavailable,
                acceptance_lookup=unavailable)
        self.assertEqual(len(self.messages()), before + 1)

    def test_completion_retained_acceptance_fail_closed(self):
        import hashlib
        from mizu import acceptance
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="complete-retained-closed",
            title="Complete retained closed", description="Complete retained closed",
            scope="Retained scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("retained-closed-run")
        stored_binding = bind_delivery(self.project, stored_seed["id"],
                                       snapshot["id"], expected_rev=2)

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="complete-retained-closed",
            title="Complete retained closed",
            description="Complete retained closed", scope="Retained scope",
            now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", now=stored_doing["updated_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            now=stored_binding["updated_at"],
            snapshot_lookup=self.snapshot_lookup)
        previous = work_view.project(
            self.messages(), SCHEMA,
            snapshot_lookup=lambda key: ({"id": snapshot["id"],
                                          "code_digest": snapshot["code_digest"]}
                                         if key == snapshot["id"] else None))[0]
        before = len(self.messages())
        before_ids = [row["id"] for row in self.messages()]

        def common(verification):
            return dict(previous=previous,
                        previous_event_id=binding["message"]["id"],
                        expected_rev=3, actor="worker", reason="Finished",
                        snapshot={"id": snapshot["id"],
                                  "code_digest": snapshot["code_digest"],
                                  "verification": verification},
                        snapshot_lookup=self.snapshot_lookup)

        scope = self._retained_scope()
        receipt, receipt_id = self._retained_receipt(snapshot["code_digest"], scope)
        acceptance._retain(self.project.root, receipt)
        valid = {"source": "retained_acceptance", "receipt_id": receipt_id,
                 "passed": True, "code_digest": snapshot["code_digest"]}
        good_lookup = self._authoritative_lookup()

        # Missing acceptance lookup fails closed.
        with self.assertRaisesRegex(
                convert_work.ConversionError,
                "requires a trusted acceptance lookup"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA, **common(valid))
        # Unknown receipt through the authoritative reader fails closed
        # before any append. Receipt-schema detail stays covered by
        # acceptance tests; the writer only reports unavailability here.
        unknown_id = "0" * 64
        unknown_verification = {"source": "retained_acceptance",
                                "receipt_id": unknown_id,
                                "passed": True,
                                "code_digest": snapshot["code_digest"]}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "acceptance receipt is unavailable"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                acceptance_lookup=good_lookup, **common(unknown_verification))
        # Receipt code digest mismatch fails closed even though the retained
        # receipt itself is valid for its own code.
        other_code = "b" * 64 if snapshot["code_digest"] != "b" * 64 else "c" * 64
        other_receipt, other_id = self._retained_receipt(other_code, scope)
        acceptance._retain(self.project.root, other_receipt)
        other_verification = {"source": "retained_acceptance",
                              "receipt_id": other_id,
                              "passed": True, "code_digest": snapshot["code_digest"]}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "acceptance receipt code mismatch"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                acceptance_lookup=good_lookup,
                **common(other_verification))
        self.assertEqual(len(self.messages()), before)
        self.assertEqual([row["id"] for row in self.messages()], before_ids)
        # The valid receipt still appends after the closed failures.
        done = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA,
            acceptance_lookup=good_lookup, **common(valid))
        self.assertEqual(len(self.messages()), before + 1)
        self.assertEqual(done["record"]["verification_scope"],
                         hashlib.sha256(convert_work.canonical(scope)).hexdigest())

    def test_completion_retained_acceptance_ci_publication_binding(self):
        import hashlib
        import json
        from mizu import acceptance
        from mizu.distribution import public_source_identity
        from mizu.publication import Publication
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="complete-retained-ci",
            title="Complete retained CI", description="Complete retained CI",
            scope="Retained scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("retained-ci-run")
        stored_binding = bind_delivery(self.project, stored_seed["id"],
                                       snapshot["id"], expected_rev=2)

        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="complete-retained-ci",
            title="Complete retained CI",
            description="Complete retained CI", scope="Retained scope",
            now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", now=stored_doing["updated_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        binding = work_writer.append_binding(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker",
            snapshot={"id": snapshot["id"], "code_digest": snapshot["code_digest"]},
            now=stored_binding["updated_at"],
            snapshot_lookup=self.snapshot_lookup)
        previous = work_view.project(
            self.messages(), SCHEMA,
            snapshot_lookup=lambda key: ({"id": snapshot["id"],
                                          "code_digest": snapshot["code_digest"]}
                                         if key == snapshot["id"] else None))[0]
        before = len(self.messages())
        before_ids = [row["id"] for row in self.messages()]

        def common(verification):
            return dict(previous=previous,
                        previous_event_id=binding["message"]["id"],
                        expected_rev=3, actor="worker", reason="Finished",
                        snapshot={"id": snapshot["id"],
                                  "code_digest": snapshot["code_digest"],
                                  "verification": verification},
                        snapshot_lookup=self.snapshot_lookup)

        good_lookup = self._authoritative_lookup()
        bound_scope = self._retained_ci_scope(snapshot["id"])
        projection = public_source_identity(snapshot["files"])

        def retain_ci(*, code_digest, scope, publication_id, evidence_sha="c" * 40):
            receipt, receipt_id = self._retained_receipt(
                code_digest, scope, schema=2,
                publication_id=publication_id, evidence_sha=evidence_sha)
            acceptance._retain(self.project.root, receipt)
            return receipt, receipt_id

        # Valid publication exactly bound to the snapshot and evidence SHA.
        publication = Publication.record_external(
            self.project.root, branch="mizu", published_sha="c" * 40,
            code_digest=snapshot["code_digest"], approval="operator-review",
            projection=projection)
        _, valid_id = retain_ci(
            code_digest=snapshot["code_digest"], scope=bound_scope,
            publication_id=publication["publication_id"])
        valid = {"source": "retained_acceptance", "receipt_id": valid_id,
                 "passed": True, "code_digest": snapshot["code_digest"]}

        # Missing publication fails closed before the queue head changes.
        missing_receipt, _ = self._retained_receipt(
            snapshot["code_digest"], bound_scope, schema=2,
            publication_id="a" * 64)
        acceptance._retain(self.project.root, missing_receipt)
        missing_id = hashlib.sha256(
            convert_work.canonical(missing_receipt)).hexdigest()
        missing = {"source": "retained_acceptance", "receipt_id": missing_id,
                   "passed": True, "code_digest": snapshot["code_digest"]}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "acceptance receipt is unavailable"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                acceptance_lookup=good_lookup, **common(missing))

        # Publication code digest mismatch fails closed.
        other_code = "b" * 64 if snapshot["code_digest"] != "b" * 64 else "c" * 64
        bad_code_publication = Publication.record_external(
            self.project.root, branch="other", published_sha="c" * 40,
            code_digest=other_code, approval="operator-review",
            projection=projection)
        _, bad_code_id = retain_ci(
            code_digest=snapshot["code_digest"], scope=bound_scope,
            publication_id=bad_code_publication["publication_id"])
        bad_code = {"source": "retained_acceptance", "receipt_id": bad_code_id,
                    "passed": True, "code_digest": snapshot["code_digest"]}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "acceptance receipt is unavailable"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                acceptance_lookup=good_lookup, **common(bad_code))

        # Published SHA mismatch fails closed.
        bad_sha_publication = Publication.record_external(
            self.project.root, branch="mizu", published_sha="d" * 40,
            code_digest=snapshot["code_digest"], approval="operator-review",
            projection=projection)
        _, bad_sha_id = retain_ci(
            code_digest=snapshot["code_digest"], scope=bound_scope,
            publication_id=bad_sha_publication["publication_id"])
        bad_sha = {"source": "retained_acceptance", "receipt_id": bad_sha_id,
                   "passed": True, "code_digest": snapshot["code_digest"]}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "acceptance receipt is unavailable"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                acceptance_lookup=good_lookup, **common(bad_sha))
        self.assertEqual(len(self.messages()), before)
        self.assertEqual([row["id"] for row in self.messages()], before_ids)

        # Schema-2 receipt bound to the wrong snapshot passes the
        # publication reader but still fails the writer binding.
        wrong_scope = self._retained_ci_scope("a" * 64)
        _, wrong_snapshot_id = retain_ci(
            code_digest=snapshot["code_digest"], scope=wrong_scope,
            publication_id=publication["publication_id"])
        wrong_snapshot = {"source": "retained_acceptance",
                          "receipt_id": wrong_snapshot_id,
                          "passed": True,
                          "code_digest": snapshot["code_digest"]}
        with self.assertRaisesRegex(
                convert_work.ConversionError, "CI snapshot mismatch"):
            work_writer.append_completion(
                self.project.kernel_queues, SCHEMA,
                acceptance_lookup=good_lookup, **common(wrong_snapshot))
        self.assertEqual(len(self.messages()), before)

        # A corrected valid receipt after failures uses the same deterministic
        # transition id and replays exactly.
        done = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA,
            acceptance_lookup=good_lookup, **common(valid))
        self.assertEqual(len(self.messages()), before + 1)
        self.assertEqual(done["record"]["verification"], valid)
        self.assertEqual(done["record"]["verification_scope"],
                         hashlib.sha256(convert_work.canonical(bound_scope)).hexdigest())
        bundle = json.loads(done["message"]["body"]["proof_bundle"])
        self.assertEqual(bundle["verification_scope"],
                         hashlib.sha256(convert_work.canonical(bound_scope)).hexdigest())
        retry = work_writer.append_completion(
            self.project.kernel_queues, SCHEMA,
            acceptance_lookup=good_lookup, **common(valid),
            now="2036-01-01T00:00:00+00:00")
        self.assertEqual(retry["message"], done["message"])
        self.assertEqual(retry["record"], done["record"])
        self.assertEqual(len(self.messages()), before + 1)

    def test_inline_completion_refuses_invalid_requests_before_append(self):
        self.configure_holder_attestation()
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="complete-invalid", title="Complete invalid",
            description="Complete invalid",
        )["record"]["work_item"]
        self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing", actor="worker")
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="complete-invalid", title="Complete invalid",
            description="Complete invalid", now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = len(self.messages())
        common = dict(previous=previous, previous_event_id=doing["message"]["id"],
                      expected_rev=2)
        fake = "a" * 64
        cases = (
            (dict(actor="worker", evidence={"statement": "ok"},
                  snapshot={"id": fake, "code_digest": fake,
                            "verification": {"passed": True, "code_digest": fake}}),
             "exactly one proof source"),
            (dict(actor="reviewer", evidence={"statement": "ok"}),
             "current holder"),
            (dict(actor="worker", evidence={}), "evidence.statement"),
            (dict(actor="worker", snapshot={"id": fake, "code_digest": fake,
                                           "verification": {"passed": True,
                                                            "code_digest": fake}}),
             "prior delivery binding"),
        )
        for kwargs, error in cases:
            with self.subTest(error=error), self.assertRaisesRegex(
                    convert_work.ConversionError, error):
                work_writer.append_completion(self.project.kernel_queues, SCHEMA,
                                              **kwargs, **common)
        self.assertEqual(len(self.messages()), before)

    def test_drop_matches_store_and_replays_as_one_completion(self):
        for suffix, state in (("open", None), ("doing", "doing"), ("blocked", "blocked")):
            with self.subTest(state=state):
                key = "drop-" + suffix
                stored_seed = self.project.work_items.create(
                    actor="worker", idempotency_key=key, title="Drop title",
                    description="Drop description", scope="Drop scope",
                )["record"]["work_item"]
                stored_previous = stored_seed
                stored_doing = None
                if state in ("doing", "blocked"):
                    stored_doing = self.project.work_items.transition(
                        stored_seed["id"], expected_rev=1, status="doing",
                        actor="worker", reason="Claimed")
                    stored_previous = stored_doing
                at = "2035-01-01T00:00:00+00:00"
                if state == "blocked":
                    stored_previous = self.project.work_items.transition(
                        stored_seed["id"], expected_rev=stored_previous["rev"],
                        status="blocked", actor="worker", reason="blocked",
                        wait={"kind": "deadline", "at": at})
                reason = "No longer needed"
                stored_drop = self.project.work_items.transition(
                    stored_seed["id"], expected_rev=stored_previous["rev"],
                    status="dropped", actor="worker", reason=reason)

                seed = work_writer.append_seed(
                    self.project.kernel_queues, SCHEMA, actor="worker",
                    idempotency_key=key, title="Drop title",
                    description="Drop description", scope="Drop scope",
                    now=stored_seed["created_at"])
                previous = next(view for view in work_view.project(
                    self.messages(), SCHEMA)
                    if view["item"] == stored_seed["id"])
                event_id = seed["message"]["id"]
                if state in ("doing", "blocked"):
                    doing = work_writer.append_transition(
                        self.project.kernel_queues, SCHEMA, previous=previous,
                        previous_event_id=event_id, expected_rev=1,
                        status="doing", actor="worker", reason="Claimed",
                        now=stored_doing["updated_at"])
                    previous = next(view for view in work_view.project(
                        self.messages(), SCHEMA)
                        if view["item"] == stored_seed["id"])
                    event_id = doing["message"]["id"]
                if state == "blocked":
                    blocked = work_writer.append_blocked(
                        self.project.kernel_queues, SCHEMA, previous=previous,
                        previous_event_id=event_id, expected_rev=2,
                        actor="worker", reason="blocked",
                        wait={"kind": "deadline", "at": at},
                        now=stored_previous["updated_at"])
                    previous = next(view for view in work_view.project(
                        self.messages(), SCHEMA)
                        if view["item"] == stored_seed["id"])
                    event_id = blocked["message"]["id"]
                dropped = work_writer.append_drop(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=event_id,
                    expected_rev=stored_previous["rev"], actor="worker",
                    reason=reason, now=stored_drop["updated_at"])

                expected_body = convert_work.chain_body(
                    stored_drop, stored_seed["id"], stored_drop["rev"],
                    "transition", SCHEMA, previous=stored_previous,
                    status="dropped", reason=reason)
                self.assertEqual(dropped["message"]["body"], expected_body)
                self.assertEqual(dropped["message"]["author"], "role:worker")
                self.assertEqual(dropped["message"]["refs"], [event_id])
                self.assertNotIn("proof", dropped["message"]["body"])
                self.assertNotIn("proof_bundle", dropped["message"]["body"])

                rows = [row for row in self.messages()
                        if row["body"].get("item") == stored_seed["id"]]
                view = work_view.project(rows, SCHEMA)[0]
                self.assertEqual((view["kind"], view["status"]),
                                 ("completion", "dropped"))
                self.assertEqual(view["reason"], reason)
                self.assertIsNone(view.get("wait"))
                self.assertFalse(any(row["body"]["kind"] == "completion"
                                     for row in rows))
                self.assertEqual(len(rows), {"open": 2, "doing": 3, "blocked": 4}[suffix])

                retry = work_writer.append_drop(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=event_id,
                    expected_rev=stored_previous["rev"], actor="worker",
                    reason=reason, now="2036-01-01T00:00:00+00:00")
                self.assertEqual(retry["message"], dropped["message"])
                self.assertEqual(retry["record"], dropped["record"])

    def test_drop_refuses_invalid_requests_before_append(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="drop-invalid", title="Drop invalid",
            description="Drop invalid",
        )["record"]["work_item"]
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="drop-invalid", title="Drop invalid",
            description="Drop invalid", now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = len(self.messages())
        for kwargs, error in (
            (dict(reason=None), "requires a reason"),
            (dict(reason="   "), "reason"),
        ):
            with self.subTest(error=error), self.assertRaisesRegex(
                    convert_work.ConversionError, error):
                work_writer.append_drop(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=seed["message"]["id"], expected_rev=1,
                    actor="worker", **kwargs)
        self.assertEqual(len(self.messages()), before)

    def test_drop_refuses_wrong_state_and_ceiling_before_append(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="drop-state", title="Drop state",
        )["record"]["work_item"]
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="drop-state", title="Drop state",
            now=stored_seed["created_at"])
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = len(self.messages())
        cases = (
            ({**previous, "holder": "role:reviewer"}, 1, "held-open"),
            ({**previous, "status": "done"}, 1, "nonterminal"),
            ({**previous, "rev": work_view.MAX_REVISIONS}, work_view.MAX_REVISIONS,
             "append_retirement"),
        )
        for changed, expected_rev, error in cases:
            with self.subTest(error=error), self.assertRaisesRegex(
                    convert_work.ConversionError, error):
                work_writer.append_drop(
                    self.project.kernel_queues, SCHEMA, previous=changed,
                    previous_event_id=seed["message"]["id"],
                    expected_rev=expected_rev, actor="worker",
                    reason="Not needed")
        self.assertEqual(len(self.messages()), before)

    def test_transition_matches_store_and_replays(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="transition-key",
            title="Transition title", origin="insight:456",
            description="Transition description", scope="Transition scope",
        )["record"]["work_item"]
        stored_current = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing",
            actor="worker", reason="start work",
        )
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="transition-key", title="Transition title",
            origin="insight:456", description="Transition description",
            scope="Transition scope", now=stored_seed["created_at"],
        )
        previous = work_view.project(self.messages(), SCHEMA)[0]
        written = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start work",
            now=stored_current["updated_at"],
        )
        expected_body = convert_work.chain_body(
            stored_current, stored_seed["id"], 2, "transition", SCHEMA,
            previous=stored_seed, status="doing", reason="start work",
        )
        self.assertEqual(written["message"]["body"], expected_body)
        self.assertEqual(written["message"]["author"], "role:worker")
        self.assertEqual(written["message"]["refs"], [seed["message"]["id"]])

        current = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(current["rev"], 2)
        self.assertEqual(current["status"], "doing")
        self.assertEqual(current["holder"], "role:worker")
        self.assertEqual(current["reason"], "start work")
        self.assertEqual(current["title"], stored_current["title"])
        self.assertEqual(current["body"], stored_current["description"])
        self.assertEqual(current["scope"], stored_current["scope"])
        self.assertEqual(current["created_at"], stored_current["created_at"])

        self.assertEqual(written["record"]["updated_at"],
                         written["message"]["at"])
        retry = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=previous,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start work",
            now="2036-01-01T00:00:00+00:00",
        )
        self.assertEqual(retry["message"], written["message"])
        self.assertEqual(retry["record"], written["record"])
        self.assertEqual(len(self.messages()), 2)

    def test_open_transition_matches_store_scope_change(self):
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="open-key", title="Open title",
            scope="Initial scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing",
            actor="worker", reason="start",
        )
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="open-key", title="Open title",
            scope="Initial scope", now=stored_seed["created_at"],
        )
        doing_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start",
            now=stored_doing["updated_at"],
        )
        stored_open = self.project.work_items.transition(
            stored_seed["id"], expected_rev=2, status="open", actor="worker",
            reason="narrow scope", scope="Narrowed scope",
        )
        current = work_view.project(self.messages(), SCHEMA)[0]
        written = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            status="open", actor="worker", reason="narrow scope",
            scope="Narrowed scope", now=stored_open["updated_at"],
        )
        expected_body = convert_work.chain_body(
            stored_open, stored_seed["id"], 3, "transition", SCHEMA,
            previous=stored_doing, status="open", reason="narrow scope",
        )
        self.assertEqual(written["message"]["body"], expected_body)
        opened = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(opened["rev"], 3)
        self.assertEqual(opened["status"], "open")
        self.assertIsNone(opened.get("holder"))
        self.assertEqual(opened["scope"], "Narrowed scope")
        self.assertEqual(opened["reason"], "narrow scope")

    def test_blank_transition_reason_fails_before_append(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blank-reason", title="Blank reason")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        for reason in ("", "   ", "\x00bad"):
            with self.subTest(reason=reason), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_transition(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=seed["message"]["id"], expected_rev=1,
                    status="doing", actor="worker", reason=reason)
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_scope_change_without_reason_fails_before_append(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="scope", title="Scope", scope="Initial scope")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_transition(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=seed["message"]["id"], expected_rev=1,
                status="doing", actor="worker", scope="Changed scope")
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_deadline_wait_matches_store_and_replays(self):
        at = "2035-01-01T00:00:00+00:00"
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="wait-key", title="Wait title",
            scope="Wait scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing",
            actor="worker", reason="start", wait={"kind": "deadline", "at": at},
        )
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="wait-key", title="Wait title",
            scope="Wait scope", now=stored_seed["created_at"],
        )
        doing_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start",
            now=stored_doing["updated_at"],
        )
        current = work_view.project(self.messages(), SCHEMA)[0]
        written = work_writer.append_wait(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", wait={"kind": "deadline", "at": at},
            now=stored_doing["updated_at"],
        )
        _, messages = convert_work.chain_plan(
            self.project.root, stored_seed["id"], SCHEMA)
        expected = next(message["body"] for message in messages
                        if message["body"]["kind"] == "wait")
        self.assertEqual(written["message"]["body"], expected)
        self.assertEqual(written["message"]["refs"], [doing["message"]["id"]])

        waited = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(waited["rev"], 2)
        self.assertEqual(waited["status"], "doing")
        self.assertEqual(waited["holder"], "role:worker")
        self.assertEqual(waited["wait"], {"kind": "deadline", "at": at})

        self.assertEqual(written["record"]["updated_at"],
                         written["message"]["at"])
        retry = work_writer.append_wait(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", wait={"kind": "deadline", "at": at},
            now="2036-01-01T00:00:00+00:00",
        )
        self.assertEqual(retry["message"], written["message"])
        self.assertEqual(retry["record"], written["record"])
        self.assertEqual(len(self.messages()), 3)

    def test_blocked_inline_wait_matches_store_and_replays(self):
        at = "2035-01-01T00:00:00+00:00"
        stored_seed = self.project.work_items.create(
            actor="worker", idempotency_key="blocked-key", title="Blocked title",
            scope="Blocked scope",
        )["record"]["work_item"]
        stored_doing = self.project.work_items.transition(
            stored_seed["id"], expected_rev=1, status="doing",
            actor="worker", reason="start",
        )
        stored_blocked = self.project.work_items.transition(
            stored_seed["id"], expected_rev=2, status="blocked",
            actor="worker", reason="blocked",
            wait={"kind": "deadline", "at": at},
        )
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blocked-key", title="Blocked title",
            scope="Blocked scope", now=stored_seed["created_at"],
        )
        doing_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=doing_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker", reason="start",
            now=stored_doing["updated_at"],
        )
        current = work_view.project(self.messages(), SCHEMA)[0]
        written = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="blocked",
            wait={"kind": "deadline", "at": at},
            now=stored_blocked["updated_at"],
        )
        _, messages = convert_work.chain_plan(
            self.project.root, stored_seed["id"], SCHEMA)
        expected_transition = next(
            message["body"] for message in messages
            if message["body"]["kind"] == "transition"
            and message["body"]["rev"] == 3)
        expected_wait = next(
            message["body"] for message in messages
            if message["body"]["kind"] == "wait"
            and message["body"]["rev"] == 3)
        body = dict(written["message"]["body"])
        inline = body.pop("wait")
        self.assertEqual(body, expected_transition)
        self.assertEqual(inline, expected_wait["body"])

        waited = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(waited["rev"], 3)
        self.assertEqual(waited["status"], "blocked")
        self.assertEqual(waited["holder"], "role:worker")
        self.assertEqual(waited["wait"], {"kind": "deadline", "at": at})
        self.assertEqual(waited["reason"], "blocked")

        self.assertEqual(written["record"]["updated_at"],
                         written["message"]["at"])
        retry = work_writer.append_blocked(
            self.project.kernel_queues, SCHEMA, previous=current,
            previous_event_id=doing["message"]["id"], expected_rev=2,
            actor="worker", reason="blocked",
            wait={"kind": "deadline", "at": at},
            now="2036-01-01T00:00:00+00:00",
        )
        self.assertEqual(retry["message"], written["message"])
        self.assertEqual(retry["record"], written["record"])
        self.assertEqual(len(self.messages()), 3)

    def test_object_resolution_waits_match_store_and_replay(self):
        target = self.project.work_items.create(
            actor="worker", idempotency_key="object-target",
            title="Target title",
        )["record"]["work_item"]
        work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="object-target", title="Target title",
            now=target["created_at"])
        wait = {"kind": "object_resolved",
                "subject": {"type": "work_item", "id": target["id"]}}
        for state in ("blocked", "doing"):
            with self.subTest(state=state):
                key = "object-" + state
                stored_seed = self.project.work_items.create(
                    actor="worker", idempotency_key=key,
                    title="Object wait title",
                    description="Object wait description",
                )["record"]["work_item"]
                if state == "doing":
                    stored_doing = self.project.work_items.transition(
                        stored_seed["id"], expected_rev=1, status="doing",
                        actor="worker", reason="start", wait=wait)
                    stored_wait = stored_doing
                else:
                    stored_doing = self.project.work_items.transition(
                        stored_seed["id"], expected_rev=1, status="doing",
                        actor="worker", reason="start")
                    stored_wait = self.project.work_items.transition(
                        stored_seed["id"], expected_rev=2, status="blocked",
                        actor="worker", reason="blocked", wait=wait)
                self.assertEqual(stored_wait["wait"], wait)

                seed = work_writer.append_seed(
                    self.project.kernel_queues, SCHEMA, actor="worker",
                    idempotency_key=key, title="Object wait title",
                    description="Object wait description",
                    now=stored_seed["created_at"])
                open_view = next(view for view in work_view.project(
                    self.messages(), SCHEMA)
                    if view["item"] == stored_seed["id"])
                doing = work_writer.append_transition(
                    self.project.kernel_queues, SCHEMA, previous=open_view,
                    previous_event_id=seed["message"]["id"], expected_rev=1,
                    status="doing", actor="worker", reason="start",
                    now=stored_doing["updated_at"])
                previous = next(view for view in work_view.project(
                    self.messages(), SCHEMA)
                    if view["item"] == stored_seed["id"])
                if state == "doing":
                    written = work_writer.append_wait(
                        self.project.kernel_queues, SCHEMA, previous=previous,
                        previous_event_id=doing["message"]["id"], expected_rev=2,
                        actor="worker", wait=wait,
                        now=stored_wait["updated_at"],
                        object_wait_query=self.object_wait_query,
                        object_wait_chain_limit=8)
                else:
                    written = work_writer.append_blocked(
                        self.project.kernel_queues, SCHEMA, previous=previous,
                        previous_event_id=doing["message"]["id"], expected_rev=2,
                        actor="worker", reason="blocked", wait=wait,
                        now=stored_wait["updated_at"],
                        object_wait_query=self.object_wait_query,
                        object_wait_chain_limit=8)

                _, messages = convert_work.chain_plan(
                    self.project.root, stored_seed["id"], SCHEMA)
                if state == "doing":
                    expected = next(
                        message["body"] for message in messages
                        if message["body"]["kind"] == "wait"
                        and message["body"]["rev"] == 2)
                    self.assertEqual(written["message"]["body"], expected)
                    expected_rev = 2
                else:
                    expected = next(
                        message["body"] for message in messages
                        if message["body"]["kind"] == "transition"
                        and message["body"]["rev"] == 3)
                    expected_wait = next(
                        message["body"] for message in messages
                        if message["body"]["kind"] == "wait"
                        and message["body"]["rev"] == 3)
                    body = dict(written["message"]["body"])
                    self.assertEqual(body.pop("wait"), expected_wait["body"])
                    self.assertEqual(body, expected)
                    expected_rev = 3
                view = next(view for view in work_view.project(
                    self.messages(), SCHEMA)
                    if view["item"] == stored_seed["id"])
                self.assertEqual((view["rev"], view["status"]),
                                 (expected_rev, state))
                self.assertEqual(view["wait"], wait)
                retry = (work_writer.append_wait if state == "doing"
                         else work_writer.append_blocked)(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", **({"wait": wait} if state == "doing"
                                       else {"wait": wait, "reason": "blocked"}),
                    now="2036-01-01T00:00:00+00:00",
                    object_wait_query=self.object_wait_query,
                    object_wait_chain_limit=8)
                self.assertEqual(retry["message"], written["message"])
                self.assertEqual(retry["record"], written["record"])

    def test_code_change_waits_match_store_and_replay(self):
        snapshot = self.make_snapshot("code-change-wait")
        wait = {"kind": "code_change", "digest": snapshot["code_digest"]}
        for state in ("blocked", "doing"):
            with self.subTest(state=state):
                key = "code-change-" + state
                stored_seed = self.project.work_items.create(
                    actor="worker", idempotency_key=key,
                    title="Code change title",
                    description="Code change description",
                )["record"]["work_item"]
                if state == "doing":
                    stored_doing = self.project.work_items.transition(
                        stored_seed["id"], expected_rev=1, status="doing",
                        actor="worker", reason="start",
                        wait={"kind": "code_change"})
                    stored_wait = stored_doing
                else:
                    stored_doing = self.project.work_items.transition(
                        stored_seed["id"], expected_rev=1, status="doing",
                        actor="worker", reason="start")
                    stored_wait = self.project.work_items.transition(
                        stored_seed["id"], expected_rev=2, status="blocked",
                        actor="worker", reason="blocked",
                        wait={"kind": "code_change"})
                self.assertEqual(stored_wait["wait"], wait)

                seed = work_writer.append_seed(
                    self.project.kernel_queues, SCHEMA, actor="worker",
                    idempotency_key=key, title="Code change title",
                    description="Code change description",
                    now=stored_seed["created_at"])
                open_view = next(view for view in work_view.project(
                    self.messages(), SCHEMA)
                    if view["item"] == stored_seed["id"])
                doing = work_writer.append_transition(
                    self.project.kernel_queues, SCHEMA, previous=open_view,
                    previous_event_id=seed["message"]["id"], expected_rev=1,
                    status="doing", actor="worker", reason="start",
                    now=stored_doing["updated_at"])
                previous = next(view for view in work_view.project(
                    self.messages(), SCHEMA)
                    if view["item"] == stored_seed["id"])
                if state == "doing":
                    written = work_writer.append_wait(
                        self.project.kernel_queues, SCHEMA, previous=previous,
                        previous_event_id=doing["message"]["id"], expected_rev=2,
                        actor="worker", wait=wait,
                        now=stored_wait["updated_at"],
                        object_wait_query=self.object_wait_query,
                        object_wait_chain_limit=8)
                else:
                    written = work_writer.append_blocked(
                        self.project.kernel_queues, SCHEMA, previous=previous,
                        previous_event_id=doing["message"]["id"], expected_rev=2,
                        actor="worker", reason="blocked", wait=wait,
                        now=stored_wait["updated_at"],
                        object_wait_query=self.object_wait_query,
                        object_wait_chain_limit=8)

                _, messages = convert_work.chain_plan(
                    self.project.root, stored_seed["id"], SCHEMA)
                if state == "doing":
                    expected = next(
                        message["body"] for message in messages
                        if message["body"]["kind"] == "wait"
                        and message["body"]["rev"] == 2)
                    self.assertEqual(written["message"]["body"], expected)
                    expected_rev = 2
                else:
                    expected = next(
                        message["body"] for message in messages
                        if message["body"]["kind"] == "transition"
                        and message["body"]["rev"] == 3)
                    expected_wait = next(
                        message["body"] for message in messages
                        if message["body"]["kind"] == "wait"
                        and message["body"]["rev"] == 3)
                    body = dict(written["message"]["body"])
                    self.assertEqual(body.pop("wait"), expected_wait["body"])
                    self.assertEqual(body, expected)
                    expected_rev = 3
                view = next(view for view in work_view.project(
                    self.messages(), SCHEMA)
                    if view["item"] == stored_seed["id"])
                self.assertEqual((view["rev"], view["status"]),
                                 (expected_rev, state))
                self.assertEqual(view["wait"], wait)
                retry = (work_writer.append_wait if state == "doing"
                         else work_writer.append_blocked)(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", **({"wait": wait} if state == "doing"
                                       else {"wait": wait, "reason": "blocked"}),
                    now="2036-01-01T00:00:00+00:00",
                    object_wait_query=self.object_wait_query,
                    object_wait_chain_limit=8)
                self.assertEqual(retry["message"], written["message"])
                self.assertEqual(retry["record"], written["record"])

    def test_wait_rejects_bad_shape_and_holder_before_append(self):
        at = "2035-01-01T00:00:00+00:00"
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="wait-bad", title="Wait bad")
        open_view = work_view.project(self.messages(), SCHEMA)[0]
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=open_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        for wait in ({"kind": "code_change"},
                     {"kind": "code_change", "digest": "bad"},
                     {"kind": "code_change", "digest": "a" * 64, "extra": 1},
                     {"kind": "object_resolved"},
                     {"kind": "object_resolved", "subject": {"type": "work_item"}},
                     {"kind": "object_resolved",
                      "subject": {"type": "work_item", "id": "bad"}},
                     {"kind": "object_resolved",
                      "subject": {"type": "work_item", "id": "wi_" + "a" * 32,
                                  "extra": 1}},
                     {"kind": "deadline"},
                     {"kind": "deadline", "at": at, "extra": 1},
                     {"kind": "deadline", "at": 123}):
            with self.subTest(wait=wait), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_wait(
                    self.project.kernel_queues, SCHEMA, previous=previous,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", wait=wait)
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_wait(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="other", wait={"kind": "deadline", "at": at})
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_blocked_rejects_wrong_state_holder_and_kind_before_append(self):
        at = "2035-01-01T00:00:00+00:00"
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="blocked-bad", title="Blocked bad")
        open_view = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=open_view,
                previous_event_id=seed["message"]["id"], expected_rev=1,
                actor="worker", wait={"kind": "deadline", "at": at})
        doing = work_writer.append_transition(
            self.project.kernel_queues, SCHEMA, previous=open_view,
            previous_event_id=seed["message"]["id"], expected_rev=1,
            status="doing", actor="worker")
        current = work_view.project(self.messages(), SCHEMA)[0]
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_blocked(
                self.project.kernel_queues, SCHEMA, previous=current,
                previous_event_id=doing["message"]["id"], expected_rev=2,
                actor="other", wait={"kind": "deadline", "at": at})
        for wait in ({"kind": "code_change"},
                     {"kind": "code_change", "digest": "bad"},
                     {"kind": "code_change", "digest": "a" * 64, "extra": 1},
                     {"kind": "object_resolved"},
                     {"kind": "object_resolved", "subject": {"type": "work_item"}},
                     {"kind": "object_resolved",
                      "subject": {"type": "work_item", "id": "bad"}},
                     {"kind": "object_resolved",
                      "subject": {"type": "work_item", "id": "wi_" + "a" * 32,
                                  "extra": 1}},
                     {"kind": "deadline"},
                     {"kind": "deadline", "at": at, "extra": 1},
                     {"kind": "deadline", "at": 123}):
            with self.subTest(wait=wait), self.assertRaises(
                    convert_work.ConversionError):
                work_writer.append_blocked(
                    self.project.kernel_queues, SCHEMA, previous=current,
                    previous_event_id=doing["message"]["id"], expected_rev=2,
                    actor="worker", wait=wait)
        self.assertEqual(len(self.messages()), 2)

    def test_transition_rejects_stale_revision_before_append(self):
        seed = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="stale", title="Stale")
        previous = work_view.project(self.messages(), SCHEMA)[0]
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_transition(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id=seed["message"]["id"], expected_rev=2,
                status="doing", actor="worker", reason="stale")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_transition(
                self.project.kernel_queues, SCHEMA, previous=previous,
                previous_event_id="0" * 32, expected_rev=1,
                status="doing", actor="worker", reason="wrong predecessor")
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_seed_retry_returns_the_committed_timestamp(self):
        first = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retry-time", title="Retry time",
            now="2035-01-01T00:00:00+00:00")
        retry = work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="retry-time", title="Retry time",
            now="2035-01-01T00:00:05+00:00")
        self.assertEqual(retry["item"], first["item"])
        self.assertEqual(retry["item"]["created_at"], first["message"]["at"])
        view = work_view.project(self.messages(), SCHEMA)[0]
        self.assertEqual(view["created_at"], retry["item"]["created_at"])

    def test_seed_rejects_nonstring_origin_before_append(self):
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="origin", title="Origin", origin={"a": 1})
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_seed_requires_retained_smoke_pairs(self):
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="smoke", title="Smoke",
                smoke_refs=["a" * 32])
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="smoke", title="Smoke",
                smoke_refs=["a" * 32], root=self.project.root)
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)

    def test_digit_led_actor_matches_store_identity(self):
        self.assertEqual(
            work_writer._item_id("0abc", "key"),
            self.project.work_items._create_id("0abc", "key"),
        )

    def test_conflicting_retry_fails_closed(self):
        work_writer.append_seed(
            self.project.kernel_queues, SCHEMA, actor="worker",
            idempotency_key="conflict", title="First",
            now="2035-01-01T00:00:00+00:00")
        with self.assertRaises(Denied):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="conflict", title="Second",
                now="2035-01-01T00:00:01+00:00")

    def test_invalid_seed_fails_before_append(self):
        before = self.project.kernel_queues._stored_head("work")
        with self.assertRaises(convert_work.ConversionError):
            work_writer.append_seed(
                self.project.kernel_queues, SCHEMA, actor="worker",
                idempotency_key="bad", title="")
        self.assertEqual(self.project.kernel_queues._stored_head("work"), before)


if __name__ == "__main__":
    unittest.main()
