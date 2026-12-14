"""Real publisher and request journals, offline adapter double."""
import dataclasses
import json
from unittest.mock import patch

from support import Fixture
from test_ci_requests import adapter_settings, runs
from mizu.ci_observation import POLL_STATE_FILE
from mizu.ci_requests import CiRequests, request_id
from mizu.distribution import public_source_identity
from mizu.fs import write_json
from mizu.publication import Publication
from mizu.publish_gap import publish_gap_fact
from mizu.unit_prompts import prompt_for, prompt_delta_for


class PublishGapTests(Fixture):
    def opening(self, capability="vcs_request", branch="main", sha="a" * 40):
        role = dataclasses.replace(self.config.roles["worker"], capabilities=(capability, "finish"))
        self.config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": role},
                                          vcs=adapter_settings(runs(sha), ci_branch=branch))
        return self.context()

    def publish(self, letter, stamp, branch="main", bound=True):
        snaps = self.project.snapshots
        (self.project.workspace / "app.py").write_text(letter)
        snap = snaps.create(snaps.capture_files(self.project.workspace), goal="Goal", state="",
                            run="offline", outcome="wait", summary=letter)
        snaps.publish(snap)
        with patch("mizu.publication.now", return_value=f"2026-01-01T00:00:0{stamp}+00:00"):
            return Publication.record_external(
                self.project.root, branch=branch, published_sha=letter * 40,
                code_digest=snap["code_digest"], approval="approval",
                projection=public_source_identity(snap["files"]), snapshots=snaps,
                snapshot_id=snap["id"] if bound else None)

    def dispatch(self, receipt):
        self.opening(sha=receipt["published_sha"]).handle("vcs_request", {
            "publication_id": receipt["publication_id"], "workflows": ["ci"]})

    def test_source_distance_not_receipt_order_and_exact_head(self):
        first = self.publish("a", 4)
        self.assertEqual(publish_gap_fact(self.opening())["gap"], 1)
        self.dispatch(first)
        near = self.publish("b", 1)
        self.assertEqual(near["schema"], 5)
        self.dispatch(near)
        self.publish("c", 2)
        self.publish("c", 3)  # A second source snapshot published at the same SHA.
        head = self.publish("d", 5)
        self.dispatch(self.publish("e", 6, "other"))
        write_json(self.project.root / POLL_STATE_FILE, {"successes": {
            "main": [{"sha": "b" * 40, "check": "ci", "run": "observed"}],
            "other": [{"sha": "d" * 40, "check": "ci", "run": "unrelated"}]}})
        fact = publish_gap_fact(self.opening())
        self.assertEqual(fact["ancestor"]["snapshot_id"], near["snapshot_id"])
        self.assertEqual(fact["gap"], 2)
        self.assertEqual(fact["pending"], ["d" * 40, "c" * 40])
        self.assertEqual(fact["observed_runs"], ["observed"])
        self.assertEqual(fact["workflows"][0]["result"], "unknown")
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=1))
        self.assertIsNone(publish_gap_fact(self.opening())["gap"])
        self.dispatch(head)
        pub, sha = head["publication_id"], head["published_sha"]
        identity = request_id(pub, sha, ["other"])
        CiRequests(self.project.root).mark_dispatch(identity, {
            "request_id": identity, "publication_id": pub, "sha": sha, "workflows": ["other"],
            "dispatched_at": "2026-01-02T00:00:00+00:00"})
        for builder in (prompt_for, prompt_delta_for):
            for cap in ("vcs_publish", "vcs_request"):
                exact = json.loads(builder(self.opening(cap)))["publish_gap"]
                self.assertEqual((exact["gap"], exact["pending"]), (0, []))
                self.assertEqual(exact["workflows"][0]["run_id"], "run-1")
            self.assertIsNone(json.loads(builder(self.opening("vcs_read")))["publish_gap"])
            self.assertIsNone(json.loads(builder(self.opening(branch="")))["publish_gap"])

    def test_missing_seek_or_snapshot_is_not_absence(self):
        self.dispatch(self.publish("a", 1))
        receipt = self.publish("b", 2)
        path = CiRequests(self.project.root)._seek_path(receipt["publication_id"])
        path.unlink()
        self.assertIsNone(publish_gap_fact(self.opening())["gap"])
        self.assertFalse(path.exists())
        write_json(self.project.root / POLL_STATE_FILE, {"failures": {"main": [
            {"sha": "b" * 40, "check": "job", "run": "42"}]}})
        fact = publish_gap_fact(self.opening())
        self.assertEqual((fact["gap"], fact["observed_runs"], fact["workflows"]), (0, ["42"], []))
        self.assertTrue(fact["may_be_incomplete"])
        unbound = self.publish("c", 3, bound=False)
        self.assertIsNone(publish_gap_fact(self.opening())["gap"])
        self.dispatch(unbound)
        self.assertEqual(publish_gap_fact(self.opening())["gap"], 0)
