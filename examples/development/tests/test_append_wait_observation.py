"""Prepare wait results from legacy immutable deliveries, without work effects."""
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import tomllib
import unittest
from unittest.mock import Mock, call, patch

from mizu_development import ci_waits
from mizu_development import proposal_waits
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.kernel import QueueStore, parse_queues

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from mizu_development.work_wait_results import ACK_QUEUE, QUEUE, append_observation, build_result

STAMP = "2026-01-01T00:00:00+00:00"
LATER = "2026-01-01T00:00:09+00:00"
HOLDER = "role:worker"
SUBJECT = {"work_item": "wi_" + "1" * 32, "rev": 2, "holder": "worker"}
SNAPSHOT = {"snapshot_id": "2" * 64, "code_digest": "3" * 64}
RECEIPT = {"publication_id": "4" * 64, "branch": "mizu", "published_sha": "5" * 40, **SNAPSHOT}
PUBLICATION = {"kind": "publication_ci", **SNAPSHOT, "branch": "mizu", "checks": ["lint", "test"]}
CI = {"kind": "ci", "publication_id": RECEIPT["publication_id"], "branch": "mizu",
      "sha": RECEIPT["published_sha"], "checks": PUBLICATION["checks"]}
PROPOSAL = {"kind": "proposal_merged", "publication_id": RECEIPT["publication_id"], "proposal_id": "42",
            "head": {"repo": "example/project", "ref": "refs/heads/mizu", "sha": CI["sha"]},
            "base": {"repo": "example/project", "ref": "refs/heads/main", "sha": "6" * 40}}


def ci_payload(wait, kind="ci", **overrides):
    event = {**SUBJECT, "kind": kind, "trust": "external-untrusted", "observed_at": STAMP,
             "publication_id": CI["publication_id"], "branch": CI["branch"], "sha": CI["sha"],
             "wait_digest": digest(canonical(wait))}
    if wait["kind"] == "publication_ci":
        event.update({key: wait[key] for key in SNAPSHOT})
    if kind == "publication_recorded":
        event["trust"] = "publication-record"
    else:
        event.update(checks=[{"check": "lint", "sha": CI["sha"], "state": "success"},
                             {"check": "test", "sha": CI["sha"], "state": "failure", "run": "run-1",
                              "started_at": STAMP, "completed_at": LATER, "job_seconds": 9}],
                     conclusion="failure", evidence_digest="7" * 64)
        if wait["kind"] == "publication_ci":
            event["snapshot_relation"] = "exact"
    return {**event, **overrides}


def event_from_record(record):
    binding = {"record_id": record["id"], "record_digest": digest(canonical(record))}
    return {**record["payload"], **binding, "ack_token": digest(canonical({"role": "worker", **binding}))}


class AppendWaitObservation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(__file__).resolve().parents[1] / "queues.toml"
        cls.queues = parse_queues(tomllib.loads(path.read_text(encoding="utf-8"))["queues"])

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.store = QueueStore(self.root, self.queues)
        self.clock = Mock(return_value=STAMP)
        self.receipt = Mock(return_value=RECEIPT)

    def wait_event(self, wait, status="blocked"):
        body = {"kind": "wait", "item": SUBJECT["work_item"], "rev": SUBJECT["rev"], "status": status,
                "title": "Example", "holder": HOLDER, "body": canonical(wait).decode()}
        return self.store.append("work", body, HOLDER)

    def source(self, wait, payload=None, *, persist=False):
        item = {"id": SUBJECT["work_item"], "rev": SUBJECT["rev"], "holder": SUBJECT["holder"],
                "wait": wait, "updated_at": STAMP}
        if wait["kind"] == "proposal_merged":
            module = proposal_waits
            record = module._envelope(item)
            if payload is not None:
                record["payload"] = payload
        else:
            module = ci_waits
            record = module._envelope(item, ci_payload(wait) if payload is None else payload)
        self.record = Mock(return_value=record)
        if persist:
            shared = module.shared_store(SimpleNamespace(root=self.root))
            shared.put(record, writer=record["writer"])
            self.record.side_effect = lambda record_id: shared.get(record_id)[0]
        return event_from_record(record)

    def append(self, event, observation):
        return append_observation(self.store, event, observation, holder=HOLDER, receipt_lookup=self.receipt,
                                  source_record_lookup=self.record, clock=self.clock)

    def test_ci_and_publication_deliveries_preserve_detail_without_work_effects(self):
        for wait, kinds in [(CI, ["ci"]), (PUBLICATION, ["publication_recorded", "ci"])]:
            event = self.wait_event(wait, status="doing" if wait is CI else "blocked")
            before = self.store.read("work", "host", cursor=0)["messages"]
            for kind in kinds:
                with self.subTest(wait=wait["kind"], kind=kind):
                    observation = self.source(wait, ci_payload(wait, kind), persist=(wait is PUBLICATION))
                    row = self.append(event, observation)
                    self.assertEqual(row, self.store.message(row["id"], "host"))
                    self.assertEqual(row["author"], "host")
                    self.assertEqual(row["refs"], [event["id"]])
                    self.assertEqual(row["body"]["detail"], canonical(observation).decode())
                    self.assertEqual(row["body"]["observed_at"], STAMP)
                    self.receipt.assert_called_with(RECEIPT["publication_id"])
                    self.record.assert_called_once_with(observation["record_id"])
            self.assertEqual(before, self.store.read("work", "host", cursor=0)["messages"])
        self.clock.assert_not_called()
        self.assertEqual(self.store.read(ACK_QUEUE, "host", cursor=0)["messages"], [])

    def test_descendant_preserves_both_snapshot_pins_and_needs_no_notice(self):
        event = self.wait_event(PUBLICATION)
        observed = {"snapshot_id": "8" * 64, "code_digest": "9" * 64}
        self.receipt.return_value = {**RECEIPT, **observed}
        payload = ci_payload(PUBLICATION, snapshot_relation="strict_descendant",
                             observed_snapshot=observed, ancestry_distance=2)
        for changes in ({"ancestry_distance": True}, {"ancestry_distance": 0}, {"observed_snapshot": SNAPSHOT},
                        {"code_digest": observed["code_digest"]}, {"snapshot_relation": "exact"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.append(event, self.source(PUBLICATION, {**payload, **changes}))
        observation = self.source(PUBLICATION, payload)
        self.assertEqual(self.append(event, observation)["body"]["detail"], canonical(observation).decode())

    def test_proposal_binds_full_wait_and_reuses_timestamp_or_tombstone(self):
        event = self.wait_event(PROPOSAL)
        observation = self.source(PROPOSAL, persist=True)
        row = self.append(event, observation)
        self.assertEqual(row["body"]["detail"], canonical(observation).decode())
        self.assertEqual(row["body"]["wait_digest"], digest(canonical(PROPOSAL)))
        self.assertEqual(row["body"]["observed_at"], STAMP)
        with patch.object(self.store, "append") as append:
            self.assertEqual(self.append(event, observation), row)
            self.store.remove(row["id"], "operator")
            self.assertIsNone(self.append(event, observation))
            append.assert_not_called()
        self.clock.assert_called_once_with()

    def test_bad_bindings_and_receipts_do_not_append(self):
        event = self.wait_event(CI)
        observation = self.source(CI)
        for changes in ({"rev": 3}, {"holder": HOLDER}, {"work_item": "wi_" + "8" * 32},
                        {"wait_digest": "8" * 64}, {"kind": "publication_recorded"}, {"ack_token": "8" * 64},
                        {"record_id": "bad/id?"}, {"record_digest": "8" * 64}):
            with self.subTest(changes=changes), self.assertRaises((Denied, ValueError)):
                self.append(event, {**observation, **changes})
        for changes in ({"holder": "role:other"}, {"status": "open"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.append({**event, "body": {**event["body"], **changes}}, observation)
        for changes in ({"publication_id": "8" * 64}, {"branch": "wrong"}, {"published_sha": "8" * 40}):
            self.receipt.return_value = {**RECEIPT, **changes}
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.append(event, observation)
        self.assertEqual(self.store.read(QUEUE, "host", cursor=0)["messages"], [])
        self.clock.assert_not_called()

    def test_requires_exact_record_envelope_digest_payload_and_id(self):
        event = self.wait_event(CI)
        observation = self.source(CI)
        record = self.record.return_value
        for changes in ({"created_at": LATER}, {"id": "ci-wait:other"}):
            self.record.return_value = {**record, **changes}
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.append(event, observation)
        self.record.return_value = record
        with self.assertRaises(ValueError):
            self.append(event, {**observation, "observed_at": LATER})

    def test_checks_must_match_pinned_names_sha_conclusion_and_terminal_state(self):
        event = self.wait_event(CI)
        payload = ci_payload(CI)
        a, b = payload["checks"]
        for changes in ({"checks": [a]}, {"checks": [a, a]}, {"checks": [a, b, b]},
                        {"checks": [a, {**b, "check": "other"}]}, {"checks": [a, {**b, "sha": "8" * 40}]},
                        {"checks": [a, {**b, "state": "pending"}]}, {"conclusion": "success"},
                        {"checks": [a, {**b, "job_seconds": 8}]}):
            with self.subTest(changes=changes), self.assertRaises((Denied, ValueError)):
                self.append(event, self.source(CI, {**payload, **changes}))
        self.assertEqual(self.store.read(QUEUE, "host", cursor=0)["messages"], [])

    def test_notice_and_exact_ci_require_same_wait_and_receipt_snapshot(self):
        event = self.wait_event(PUBLICATION)
        for kind in ("publication_recorded", "ci"):
            payload = ci_payload(PUBLICATION, kind)
            for record_changes, receipt_changes in (({"snapshot_id": "8" * 64}, {}),
                                                     ({}, {"snapshot_id": "8" * 64}),
                                                     ({}, {"code_digest": "8" * 64}),
                                                     ({}, {"snapshot_id": None})):
                self.receipt.return_value = {**RECEIPT, **receipt_changes}
                with (self.subTest(kind=kind, record=record_changes, receipt=receipt_changes),
                      self.assertRaises(ValueError)):
                    self.append(event, self.source(PUBLICATION, {**payload, **record_changes}))

    def test_proposal_rejects_moved_base_and_receipt_head_mismatches(self):
        event = self.wait_event(PROPOSAL)
        observation = self.source(PROPOSAL)
        payload = self.record.return_value["payload"]
        changed = {**PROPOSAL, "base": {**PROPOSAL["base"], "sha": "8" * 40}}
        with self.assertRaises(ValueError):
            self.append(event, self.source(PROPOSAL, {**payload, "wait": changed}))
        self.source(PROPOSAL)
        for changes in ({"published_sha": "8" * 40}, {"branch": "moved"}):
            self.receipt.return_value = {**RECEIPT, **changes}
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.append(event, observation)
        self.clock.assert_not_called()

    def test_append_uncertainty_reads_the_same_id_and_rejects_conflicts(self):
        event = self.wait_event(PROPOSAL)
        observation = self.source(PROPOSAL)
        args = build_result("proposal_merged", event, holder=HOLDER, observed_at=LATER, detail=observation)
        append, read = self.store.append, self.store.message
        with (patch.object(self.store, "append", side_effect=OSError("not committed")),
              self.assertRaisesRegex(OSError, "not committed")):
            self.append(event, observation)

        def finish_in_parallel(queue, actor, **kwargs):
            append(queue, actor=actor, **args)
            return append(queue, actor=actor, **kwargs)  # Different proposal timestamp raises Denied.

        with (patch.object(self.store, "append", side_effect=finish_in_parallel),
              patch.object(self.store, "message", wraps=read) as point_read):
            row = self.append(event, observation)
            self.assertEqual(row["body"]["observed_at"], LATER)
            self.assertEqual(point_read.call_args_list, [call(args["id"], "host")] * 2)

        other_event = self.wait_event(PROPOSAL)
        args = build_result("proposal_merged", other_event, holder=HOLDER, observed_at=LATER, detail=observation)
        args["body"]["wait_rev"] += 1
        with (patch.object(self.store, "append", side_effect=finish_in_parallel),
              self.assertRaisesRegex(ValueError, "exact work wait event")):
            self.append(other_event, observation)

    def test_append_post_commit_io_failure_or_concurrent_removal(self):
        observation = self.source(CI)
        append = self.store.append
        for remove in (False, True):
            event = self.wait_event(CI)

            def interrupt(*args, **kwargs):
                row = append(*args, **kwargs)
                if remove:
                    self.store.remove(row["id"], "host")
                raise OSError("uncertain append")

            with self.subTest(remove=remove), patch.object(self.store, "append", side_effect=interrupt):
                row = self.append(event, observation)
                if remove:
                    self.assertIsNone(row)
                else:
                    self.assertEqual(row, self.store.message(row["id"], "host"))
