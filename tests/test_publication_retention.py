"""Reference-based publication receipt end of life at the writer (offline)."""
import contextlib
import dataclasses
import datetime as dt
import json
import os
import sqlite3
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import mizu.fs

from support import ci_binding, CitationFixture, bind_delivery, set_project_target, with_vcs_wait_driver
from mizu_development import open_pages, waits
from mizu.cli import execute, parser
from mizu import acceptance
from mizu_development import ci_acceptance, ci_requests, ci_waits, publication_retention
from mizu.config import load
from mizu_development.driver_config import EvidenceBounds
from mizu_development.ci_requests import CiRequests, request_id
from mizu.distribution import public_source_identity
from mizu.errors import Denied, LimitExceeded, MissingPublicationReceipt, PublicationUncertain
from mizu.fs import canonical, digest
from mizu.project import Project
from mizu_development.publication import (EXTERNAL_OP, KEY_INDEX_DIR, KEY_INDEX_FILE,
                              RECEIPT_FILE, ObsoletePublicationKeyIndex, Publication)

BRANCH = "published"
APPROVAL = "operator-approval"
PROJECTION = public_source_identity({})


def _fact(sha, **changes):
    base = {"schema": 1, "repository": "1" * 64, "remote": "origin",
            "target_ref": "refs/heads/main", "target_oid": "a" * 40,
            "published_oid": sha, "merge_bases": ["a" * 40],
            "target_is_ancestor": True,
            "observed_at": "2026-03-01T00:00:00+00:00"}
    base.update(changes)
    return base


def _target(**changes):
    base = {"repository": "1" * 64, "remote": "origin",
            "target_ref": "refs/heads/main", "version": 1}
    base.update(changes)
    return base


def _publication_id(number):
    """The identity the fixture's ``record(number)`` writes."""
    identity = {"op": EXTERNAL_OP, "branch": BRANCH,
                "published_sha": f"{number:040x}",
                "code_digest": f"{number + 1000:064x}",
                "projection_schema": PROJECTION["schema"],
                "projection_algorithm": PROJECTION["algorithm"],
                "projection_digest": PROJECTION["digest"]}
    return digest(canonical(identity))


def _hard_stop_at_receipt_write(config_file, number):
    """Child process entry: exit hard at entry to the receipt writer."""
    from mizu.config import load
    from mizu.project import Project

    root = Project(load(Path(config_file)), "sample").root

    def stop(*_args, **_kwargs):
        os._exit(73)  # no Python handler or cleanup runs after a hard stop

    with patch.object(Publication, "_write", side_effect=stop):
        Publication.record_external(
            root, branch=BRANCH, published_sha=f"{number:040x}",
            code_digest=f"{number + 1000:064x}", approval=APPROVAL,
            projection=PROJECTION, policy=EvidenceBounds(record_limit=3))


class RetentionFixture(CitationFixture):
    def setUp(self):
        super().setUp()
        self.config = with_vcs_wait_driver(self.config, updates={
            "poll_enabled": True, "poll_proposals_enabled": True,
            "observation_queue": "proposals", "ci_branch": BRANCH,
            "command": ["configured-adapter"]})
        self.project = Project(self.config, "sample")
        self.root = self.project.root
        self.directory = self.root / "evidence" / "publications"
        self.index_path = self.root / "evidence" / KEY_INDEX_DIR / KEY_INDEX_FILE
        self.policy = EvidenceBounds(record_limit=3)
        self.clock = [0]
        patcher = patch("mizu_development.publication.now", side_effect=self._stamp)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _stamp(self):
        self.clock[0] += 1
        return (dt.datetime(2026, 3, 1, tzinfo=dt.timezone.utc)
                + dt.timedelta(seconds=self.clock[0])).isoformat()

    def record(self, number, *, code=None, branch=BRANCH, **extra):
        arguments = {"branch": branch, "published_sha": f"{number:040x}",
                     "code_digest": f"{number + 1000:064x}" if code is None else code,
                     "approval": APPROVAL, "projection": PROJECTION, "policy": self.policy}
        arguments.update(extra)
        return Publication.record_external(self.root, **arguments)

    def ids(self):
        return {path.name.split(".")[0] for path in self.directory.iterdir()
                if RECEIPT_FILE.fullmatch(path.name)}

    def seek_ids(self):
        directory = self.root / "evidence" / "ci-requests" / "seek"
        return {path.name for path in directory.iterdir()} if directory.is_dir() else set()

    def index(self):
        return json.loads(self.index_path.read_text(encoding="utf-8"))

    def block(self, key, wait):
        store = self.project.work_items
        seed = store.create(actor="worker", idempotency_key=key, title="Wait")["record"]["work_item"]
        return store.transition(seed["id"], expected_rev=1, status="blocked",
                                actor="worker", wait=wait)


class CollectionTests(RetentionFixture):

    def test_unreferenced_receipts_end_at_the_writer(self):
        records = [self.record(index) for index in range(1, 6)]
        # Every write retires receipts nothing references, well below the
        # record bound; the last write leaves only its incoming receipt.
        self.assertEqual(self.ids(), {records[-1]["publication_id"]})
        index = self.index()
        self.assertEqual({entry["publication_id"] for entry in index["entries"]}, self.ids())
        self.assertEqual({value for key in index["keys"]
                          for value in key["publication_ids"]}, self.ids())
        self.assertFalse(index["incomplete"])
        self.assertEqual(Publication.list_receipts(self.root, policy=self.policy)["total"], 1)

    def test_retained_queue_citations_end_with_the_body(self):
        queues = self.project.kernel_queues
        def publish(number):
            return self.record(number, queues=self.config.queues)["publication_id"]

        inline = publish(1)
        first = queues.append("work", {"kind": "transition", "wait": json.dumps({"publication_id": inline})}, "host")
        overlay = publish(2)
        second = queues.append("work", {"kind": "wait", "body": json.dumps({"publication_id": overlay})}, "host")
        for _ in range(12):
            queues.append("work", {"kind": "item", "body": "plain text"}, "host")
        self.policy = EvidenceBounds(record_limit=10)
        publish(3)
        product = Publication(self.root, "e" * 40, "f" * 64, BRANCH, "push",
                              projection=PROJECTION, queues=self.config.queues)
        intent, _ = product.prepare(APPROVAL, "run-ref")
        product.mark_dispatch()
        product.complete(intent, "1" * 40)
        latest = publish(4)
        self.assertEqual(self.ids(), {inline, overlay, latest})
        queues.remove(first["id"], "host")
        latest = publish(5)
        self.assertEqual(self.ids(), {overlay, latest})
        queues.remove(second["id"], "host")
        latest = publish(6)
        self.assertEqual(self.ids(), {latest})

    def test_uncertain_queue_history_skips_collection_until_retry(self):
        queues = self.project.kernel_queues
        for _ in range(4):
            queues.append("work", {"kind": "transition", "wait": "{}"}, "host")
        def publish(number):
            self.record(number, queues=self.config.queues)

        publish(1)
        publish(2)  # four unrelated bodies, no citations against the three-record budget
        self.assertEqual(self.ids(), {_publication_id(2)})
        index = self.root / "queues/work/citations.sqlite3"
        index.unlink()  # legacy store: no negative facts until a complete scan
        publish(3)
        self.assertEqual(self.ids(), {_publication_id(2), _publication_id(3)})
        self.policy = EvidenceBounds(record_limit=10)
        with mizu.fs.lock(self.root / "locks/queues.lock"):
            publish(4)
        intent = self.root / "queues/intent.json"
        intent.write_text("{}")
        publish(5)
        self.assertEqual(len(self.ids()), 4)
        intent.unlink()
        publish(6)
        self.assertEqual(self.ids(), {_publication_id(6)})
        self.policy = EvidenceBounds(record_limit=3)
        publish(7)
        self.assertEqual(self.ids(), {_publication_id(7)})

    def test_unavailable_citations_do_not_block_queue_writes(self):
        queues = self.project.kernel_queues
        queues.queues["other"] = dataclasses.replace(queues.queues["work"], name="other")
        first = self.record(1)["publication_id"]
        item = {"kind": "item"}
        old = queues.append("work", item, "host")
        index = self.root / "queues/work/citations.sqlite3"
        stale = index.read_bytes()
        index.write_bytes(b"not a database")
        queues.append("work", {"kind": "transition", "wait": json.dumps({"publication_id": first})}, "host")
        queues.remove(old["id"], "host")
        queues.append("other", item, "host")
        self.assertFalse((self.root / "queues/intent.json").exists())
        self.record(2, queues=queues.queues)
        self.assertEqual(len(self.ids()), 2)

        index.write_bytes(stale)
        for _ in range(3):
            queues.append("work", item, "host")
        self.record(3, queues=queues.queues)  # four retained bodies exceed the rebuild budget
        self.assertEqual(len(self.ids()), 3)
        self.policy = EvidenceBounds(record_limit=10)
        self.record(4, queues=queues.queues)
        self.assertEqual(self.ids(), {first, _publication_id(4)})

    def test_interrupted_append_cannot_skip_citation_on_replay(self):
        queues = self.project.kernel_queues
        first = self.record(1)["publication_id"]
        queues.append("work", {"kind": "item"}, "host")
        body = {"kind": "transition", "wait": json.dumps({"publication_id": first})}
        with patch.object(queues, "_update_citations", side_effect=OSError), self.assertRaises(OSError):
            queues.append("work", body, "host")
        queues.append("work", {"kind": "item"}, "host")  # recover, then advance again
        self.record(2, queues=queues.queues)
        self.record(3, queues=queues.queues)
        self.assertEqual(self.ids(), {first, _publication_id(3)})

    def test_citation_survives_count_prefix_until_last_referrer_removed(self):
        queues = self.project.kernel_queues
        queues.queues["counted"] = dataclasses.replace(queues.queues["work"], name="counted", retain_last=1)
        first = self.record(1)["publication_id"]
        cited = queues.append("counted", {"kind": "transition", "wait": json.dumps({"publication_id": first})},
                              "host")
        holder = queues.append("work", {"kind": "item"}, "host", refs=[cited["id"]])
        for _ in range(3):
            queues.append("counted", {"kind": "item"}, "host")
        self.assertGreater(queues._retained("counted"), cited["seq"])
        self.record(2, queues=queues.queues)
        self.assertIn(first, self.ids())
        queues.remove(holder["id"], "host")
        self.record(3, queues=queues.queues)
        self.assertEqual(self.ids(), {_publication_id(3)})

    def test_changed_declaration_and_incomplete_citation_index(self):
        queues = self.project.kernel_queues
        first = self.record(1)["publication_id"]
        queues.append("work", {"kind": "item", "body": json.dumps({"receipt": first})}, "host")
        # An empty candidate set cannot authorize collection under a new
        # declaration requiring a missing member.
        required = dict(self.config.queues, work=dataclasses.replace(
            queues.queues["work"], receipt_refs=("kind=item:body.required",)))
        self.record(2, queues=required)
        self.assertIn(first, self.ids())
        changed = dict(self.config.queues, work=dataclasses.replace(
            queues.queues["work"], receipt_refs=("kind=item:body.receipt",)))
        self.record(3, queues=changed)
        self.assertIn(first, self.ids())
        path = self.root / "queues/work/citations.sqlite3"
        with contextlib.closing(sqlite3.connect(path)) as db, db:
            self.assertEqual(db.execute("DELETE FROM candidates").rowcount, 1)
        self.record(4, queues=changed)
        self.assertEqual(len(self.ids()), 3)

    def test_unreferenced_snapshot_receipt_does_not_pin_itself(self):
        snapshots = self.project.snapshots
        (self.project.workspace / "app.py").write_text("Unpublished capture")
        snapshot = snapshots.create(snapshots.capture_files(self.project.workspace),
                                    goal="Goal", state="State", run=None,
                                    outcome="wait", summary="Capture to publish externally")
        bound = self.record(1, code=snapshot["code_digest"], snapshot_id=snapshot["id"])
        newest = self.record(2)
        self.assertEqual(self.ids(), {newest["publication_id"]})
        self.assertNotIn(bound["publication_id"], self.ids())

    def test_local_proofs_do_not_spend_publication_discovery_budget(self):
        scope = {"commands": ["test"], "image": "sha256:" + "a" * 64,
                 "execution": "b" * 64, "environment": "c" * 64}
        for n in range(self.policy.record_limit + 1):
            run = f"{n:032x}"
            acceptance._retain(self.root, {
                "schema": 1, "code_digest": "d" * 64, "scope": scope, "passed": True,
                "producer": {"kind": "verify", "id": run, "run": run},
                "commands": [{"id": run, "exit_code": 0, "reason": "exited"}]})
        base = self.root / "evidence/acceptance"
        local = next((base / "local").iterdir())
        ci = base / "objects"
        ci.mkdir()
        misplaced = ci / local.name
        misplaced.write_bytes(local.read_bytes())
        with self.assertRaisesRegex(Denied, "Duplicate"):
            acceptance.get(self.root, local.stem)
        local.unlink()
        deployment = self.project.config.deployment
        for read in (lambda: acceptance.get(self.root, local.stem, deployment=deployment),
                     lambda: acceptance.recover(self.root, deployment=deployment),
                     lambda: list(ci_acceptance.publication_pins(self.root, self.policy.record_limit))):
            with self.assertRaisesRegex(Denied, "Misplaced"):
                read()
        first, second = self.record(1), self.record(2)
        self.assertEqual(self.ids(), {first["publication_id"], second["publication_id"]})
        misplaced.rename(local)
        acceptance.recover(self.root)
        self.assertEqual(acceptance.audit(self.root), self.policy.record_limit + 1)
        bad = ci / ("f" * 64 + ".json")
        bad.write_bytes(b"{}")
        self.record(3)
        self.assertEqual(len(self.ids()), 3)  # Unknown dependencies keep everything.
        bad.unlink()
        with patch.object(acceptance, "get", side_effect=AssertionError("local proof read")):
            latest = self.record(4)
        self.assertEqual(self.ids(), {latest["publication_id"]})

    def test_repeated_no_ci_publications_leave_no_orphan_seek_proofs(self):
        records = [self.record(number) for number in range(1, 6)]
        live = records[-1]["publication_id"]
        self.assertEqual(self.ids(), {live})
        self.assertEqual(self.seek_ids(), {live + ".json"})
        store = CiRequests(self.root)
        self.assertEqual(store._seek_read(live), ([], False))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            pages = store.matching_many({"head": ([live], dt.date(2026, 3, 1))})
        self.assertEqual(pages, {"head": {"items": [], "incomplete": False}})

    def test_failed_receipt_persistence_leaves_no_orphan_seek_proof(self):
        with patch.object(Publication, "_write",
                          side_effect=OSError("receipt write refused")):
            with self.assertRaisesRegex(OSError, "receipt write refused"):
                self.record(1)
        self.assertEqual(self.ids(), set())
        self.assertEqual(self.seek_ids(), set())
        clean = self.record(2)
        self.assertEqual(self.seek_ids(), {clean["publication_id"] + ".json"})
        store = CiRequests(self.root)
        self.assertEqual(store._seek_read(clean["publication_id"]), ([], False))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            page = store.matching([clean["publication_id"]], not_before=dt.date(2026, 3, 1))
        self.assertEqual(page, {"items": [], "incomplete": False})

    def test_committed_receipt_keeps_its_proof_after_write_failure(self):
        real_write = Publication._write

        def commit_then_fail(store, kind, record):
            real_write(store, kind, record)
            raise OSError("directory sync refused")

        with patch.object(Publication, "_write", commit_then_fail):
            with self.assertRaisesRegex(OSError, "directory sync refused"):
                self.record(1)
        committed = next(iter(self.ids()))
        # Proof-before-receipt with a receipt that landed keeps both: every
        # retained receipt owns a valid proof and no orphan is left behind.
        self.assertEqual(self.seek_ids(), {committed + ".json"})
        self.assertEqual(CiRequests(self.root)._seek_read(committed), ([], False))
        self.assertEqual(Publication.read_receipt(
            self.root, committed)["publication_id"], committed)
        clean = self.record(2)
        self.assertEqual(self.seek_ids(),
                         {committed + ".json", clean["publication_id"] + ".json"})
        listing = Publication.list_receipts(self.root, policy=self.policy)
        self.assertEqual(listing["total"], 2)
        self.assertEqual({row["publication_id"] for row in listing["publications"]},
                         {committed, clean["publication_id"]})

    def test_hard_stop_reclaims_only_the_pending_creation_without_listing(self):
        crashed = _publication_id(1)
        tests = str(Path(__file__).resolve().parent)
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(
            [str(Path(tests).parent / "src"), tests, env.get("PYTHONPATH", "")])
        child = subprocess.run(
            [sys.executable, "-c",
             "import sys; from test_publication_retention import "
             "_hard_stop_at_receipt_write as run; run(sys.argv[1], int(sys.argv[2]))",
             str(self.file), "1"],
            capture_output=True, text=True, env=env,
            cwd=str(Path(tests).parent), check=False)
        self.assertEqual(child.returncode, 73, child.stderr)
        self.assertEqual(self.ids(), set())
        # Proof-before-receipt leaves one bounded orphan on a hard stop: the
        # empty proof without a receipt. It must not accumulate.
        self.assertEqual(self.seek_ids(), {crashed + ".json"})
        self.assertEqual(CiRequests(self.root)._seek_read(crashed), ([], False))

        pending = self.index_path.parent / "create-pending.json"
        self.assertEqual(json.loads(pending.read_bytes())["publication_id"], crashed)
        ci = CiRequests(self.root)
        unrelated = ci._seek_path("0" * 64)
        mizu.fs.write_json(unrelated, ci._seek_preflight("0" * 64, []))
        real_listdir = os.listdir

        def check_dir(path):
            self.assertNotEqual(path, unrelated.parent)
            return real_listdir(path)

        with patch("os.listdir", check_dir):
            clean = self.record(2)
        self.assertFalse(pending.exists())
        self.assertEqual(self.ids(), {clean["publication_id"]})
        self.assertEqual(self.seek_ids(), {clean["publication_id"] + ".json", unrelated.name})

    def test_invalid_pending_journal_names_file_and_preserves_evidence(self):
        first = self.record(1)
        pending = self.index_path.parent / "create-pending.json"
        current = {"schema": 1, "publication_id": "invalid",
                   "history_transition": None}
        malformed = (canonical(first["publication_id"]),
                     canonical({**current, "checksum": digest(canonical(current))}))
        evidence = self.root / "evidence"

        def files():
            return {path.relative_to(evidence): path.read_bytes()
                    for path in evidence.rglob("*") if path.is_file()}

        for raw in malformed:
            pending.write_bytes(raw)
            before = files()
            with self.assertRaisesRegex(
                    Denied, r"evidence/publication-keys/create-pending\.json"):
                self.record(1)
            self.assertEqual(files(), before)

    def test_seek_sync_failure_prevents_receipt_exposure(self):
        real_sync = mizu.fs.sync_dir

        def refuse_seek_sync(path):
            if Path(path).name == "seek":
                raise OSError("seek directory sync refused")
            return real_sync(path)

        with patch("mizu.fs.sync_dir", side_effect=refuse_seek_sync):
            with self.assertRaises(PublicationUncertain) as raised:
                self.record(1)
        self.assertRegex(str(raised.exception.__cause__), "seek directory sync refused")
        self.assertEqual(self.ids(), set())
        self.assertEqual(self.seek_ids(), set())
        clean = self.record(1)
        self.assertEqual(self.seek_ids(), {clean["publication_id"] + ".json"})

    def test_missing_and_invalid_proofs_prevent_collection_without_scan(self):
        first = self.record(1)["publication_id"]
        proof = CiRequests(self.root)._seek_path(first)
        proof.unlink()
        with patch.object(CiRequests, "_rows", side_effect=AssertionError("shared scan")):
            second = self.record(2)["publication_id"]
            self.assertEqual(self.ids(), {first, second})
            self.assertFalse(proof.exists())
            proof.write_bytes(b"{}")
            third = self.record(3)["publication_id"]
            self.assertEqual(self.ids(), {first, second, third})
            self.assertEqual(proof.read_bytes(), b"{}")

    def test_successful_publication_establishes_empty_proof_without_scan(self):
        record = self.record(1)
        publication_id = record["publication_id"]
        self.assertEqual(self.seek_ids(), {publication_id + ".json"})
        store = CiRequests(self.root)
        self.assertEqual(store._seek_read(publication_id), ([], False))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            page = store.matching([publication_id], not_before=dt.date(2026, 3, 1))
        self.assertEqual(page, {"items": [], "incomplete": False})

    def test_request_entries_survive_a_later_creation_proof_attempt(self):
        pinned = self.record(1)
        publication_id = pinned["publication_id"]
        identity = request_id(publication_id, pinned["published_sha"], ["ci"])
        CiRequests(self.root).mark_dispatch(identity, {
            **ci_binding(identity, publication_id),
            "sha": pinned["published_sha"], "workflows": ["ci"],
            "dispatched_at": "2026-03-01T00:00:00+00:00", "attempt": 1, "covered": []})
        grown = [(identity, "2026-03-01")]
        store = CiRequests(self.root)
        self.assertEqual(store._seek_read(publication_id), (grown, False))

        # Recreate the receipt out of band with a proof already carrying a
        # real request. The writer's creation step must leave those entries.
        (self.directory / f"{publication_id}.external.json").unlink()
        recreated = self.record(1)
        self.assertEqual(recreated["publication_id"], publication_id)
        self.assertEqual(store._seek_read(publication_id), (grown, False))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            page = store.matching([publication_id], not_before=dt.date(2026, 3, 1))
        self.assertEqual(page, {"items": [identity], "incomplete": False})

    def test_retirement_preserves_a_surviving_seek_index_and_first_lookup(self):
        pinned = self.record(1)
        identity = request_id(pinned["publication_id"], pinned["published_sha"], ["ci"])
        CiRequests(self.root).mark_dispatch(identity, {
            **ci_binding(identity, pinned["publication_id"]),
            "sha": pinned["published_sha"], "workflows": ["ci"],
            "dispatched_at": "2026-03-01T00:00:00+00:00", "attempt": 1, "covered": []})
        for number in (2, 3):
            retired = self.record(number)
        newest = self.record(4)
        live = {pinned["publication_id"], newest["publication_id"]}
        self.assertEqual(self.ids(), live)
        self.assertEqual(self.seek_ids(), {value + ".json" for value in live})
        self.assertNotIn(retired["publication_id"] + ".json", self.seek_ids())
        store = CiRequests(self.root)
        self.assertEqual(store._seek_read(pinned["publication_id"]),
                         ([(identity, "2026-03-01")], False))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            page = store.matching([pinned["publication_id"]], not_before=dt.date(2026, 3, 1))
        self.assertEqual(page, {"items": [identity], "incomplete": False})

    def test_queue_message_damage_pins_history_candidates_without_old_history(self):
        # Queue authority: real retained message damage pins history-named
        # receipts instead of retiring them; no legacy file history exists.
        self.policy = EvidenceBounds(record_limit=10)
        exact = self.record(1)
        item = self.block("queue-damage", {
            "kind": "ci", "publication_id": exact["publication_id"], "checks": ["unit"]})
        from mizu_development.work_history import history_id
        from mizu.kernel import QueueStore
        from mizu_development.work_history import HISTORY_QUEUE, _HISTORY_DECL
        qstore = QueueStore(self.root, {HISTORY_QUEUE: _HISTORY_DECL})
        seq = qstore._id_pointer(history_id(item["id"], 1))["seq"]
        message_path = (self.root / "queues" / "work_history" / "messages"
                        / f"{seq:020d}.json")
        raw = message_path.read_bytes()
        message_path.write_bytes(b"{corrupt")
        try:
            unrelated = self.record(2)
            # Damaged history cannot prove non-reference, so the unrelated
            # receipt stays pinned alongside the incoming and newest.
            self.assertIn(unrelated["publication_id"], self.ids())
            self.assertIn(exact["publication_id"], self.ids())
        finally:
            message_path.write_bytes(raw)

    def test_ended_ci_wait_keeps_its_receipt_while_unrelated_receipts_retire(self):
        self.policy = EvidenceBounds(record_limit=10)
        exact = self.record(1)
        item = self.block("ended-ci-wait", {
            "kind": "ci", "publication_id": exact["publication_id"], "checks": ["unit"]})
        item_id = item["id"]
        opened = self.project.work_items.transition(
            item_id, expected_rev=2, status="open", actor="worker", reason="Pause work")

        unrelated = self.record(2)
        newest = self.record(3)
        self.assertEqual(self.ids(), {exact["publication_id"], newest["publication_id"]})
        self.assertNotIn(unrelated["publication_id"], self.ids())
        self.assertEqual(Publication.read_receipt(self.root, exact["publication_id"]), exact)
        self.assertEqual(self.project.work_items.get(item_id), opened)
        claimed = self.project.work_items.transition(
            item_id, expected_rev=opened["rev"], status="doing", actor="worker")
        self.assertEqual(claimed["status"], "doing")

    def test_missing_exact_wait_receipt_is_readable_and_can_be_replaced(self):
        self.policy = EvidenceBounds(record_limit=10)
        exact = self.record(1)
        item = self.block("missing-ci-wait", {
            "kind": "ci", "publication_id": exact["publication_id"], "checks": ["unit"]})
        item_id = item["id"]
        receipt_path = self.directory / f"{exact['publication_id']}.external.json"
        receipt_path.unlink()

        store = self.project.work_items
        current = store.get(item_id)
        self.assertEqual(current["status"], "blocked")
        history = store.explain(item_id, limit=10)["history"]
        self.assertEqual(history[-1]["wait"]["publication_id"], exact["publication_id"])
        unresolved = waits.liveness(store, current["wait"], None, item=current)
        self.project.prepare_queues("worker")
        self.assertEqual(store.get(item_id), current)
        self.assertEqual((unresolved["state"], unresolved["reason"]),
                         ("unknown", "publication_receipt_missing"))
        opened = store.transition(item_id, expected_rev=current["rev"], status="open",
                                  actor="worker", reason="Replace the absent receipt wait")
        claimed = store.transition(item_id, expected_rev=opened["rev"], status="doing",
                                   actor="worker")
        self.assertEqual(claimed["status"], "doing")

        seed = store.create(actor="worker", idempotency_key="missing-ci-new-wait",
                            title="Do not register missing evidence")["record"]["work_item"]
        with self.assertRaises(MissingPublicationReceipt):
            store.transition(seed["id"], expected_rev=seed["rev"], status="blocked",
                             actor="worker", wait={"kind": "ci",
                             "publication_id": exact["publication_id"], "checks": ["unit"]})

    def test_missing_proposal_receipt_is_readable_and_can_be_replaced(self):
        self.policy = EvidenceBounds(record_limit=10)
        exact = self.record(1)

        def normalize(store, value, *, stored=False):
            return {**value,
                    "head": {"repo": "owner/repo", "ref": "refs/heads/" + BRANCH,
                             "sha": exact["published_sha"]},
                    "base": {"repo": "owner/repo", "ref": "main", "sha": "d" * 40}}

        with patch("mizu_development.proposal_waits.normalize", side_effect=normalize):
            item = self.block("missing-proposal-wait", {
                "kind": "proposal_merged", "proposal_id": "forge:owner/repo#1",
                "publication_id": exact["publication_id"]})
        receipt_path = self.directory / f"{exact['publication_id']}.external.json"
        receipt_path.unlink()
        store = self.project.work_items
        current = store.get(item["id"])
        self.assertEqual(current["status"], "blocked")
        history = store.explain(item["id"], limit=10)["history"]
        self.assertEqual(history[-1]["wait"]["publication_id"], exact["publication_id"])
        unresolved = waits.liveness(store, current["wait"], None, item=current)
        self.assertEqual((unresolved["state"], unresolved["reason"]),
                         ("unknown", "publication_receipt_missing"))
        opened = store.transition(item["id"], expected_rev=current["rev"], status="open",
                                  actor="worker", reason="Replace the absent proposal receipt")
        self.assertEqual(store.get(item["id"]), opened)

    def test_unbound_supersession_receipt_stays_replayable_after_history_rollover(self):
        self.policy = EvidenceBounds(record_limit=10)
        snapshots = self.project.snapshots
        snapshots.history_index = 8
        baseline = snapshots.get()
        store = self.project.work_items
        seed = store.create(actor="worker", idempotency_key="unbound-proof",
                            title="Wait for a published descendant")["record"]["work_item"]
        bind_delivery(self.project, seed["id"], baseline["id"])
        store.transition(seed["id"], expected_rev=3, status="blocked", actor="worker",
                         wait={"kind": "publication_ci", "snapshot_id": baseline["id"],
                               "checks": ["unit"]})

        def publish_snapshot(label):
            (self.project.workspace / "retention-snapshot.txt").write_text(label, encoding="utf-8")
            capture = snapshots.capture_files(self.project.workspace)
            child = snapshots.create(capture, goal="Goal", state="State", run=None,
                                     outcome="wait", summary=label)
            snapshots.publish(child)
            return child

        target = publish_snapshot("unbound receipt target")
        receipt = self.record(1, code=target["code_digest"])
        self.project.prepare_queues("worker")
        opened = store.get(seed["id"])
        self.assertEqual(opened["status"], "open")
        self.assertEqual(opened["wait_resolution"]["evidence"]["publication_id"],
                         receipt["publication_id"])
        self.assertNotIn("snapshot_id", receipt)

        for number in range(8):
            publish_snapshot(f"roll past target {number}")
        self.assertNotIn(target["id"], snapshots._history_ids())
        unrelated = self.record(2)
        newest = self.record(3)
        self.assertEqual(self.ids(), {receipt["publication_id"], newest["publication_id"]})
        self.assertNotIn(unrelated["publication_id"], self.ids())
        self.assertEqual(store.get(seed["id"]), opened)

    def test_unreferenced_receipt_retires_below_the_record_bound_on_an_ordinary_write(self):
        self.policy = EvidenceBounds(record_limit=10)
        first = self.record(1)
        second = self.record(2)
        index = self.index()
        self.assertLess(len(index["entries"]), self.policy.record_limit)
        self.assertEqual(self.ids(), {second["publication_id"]})
        self.assertEqual([entry["publication_id"] for entry in index["entries"]],
                         [second["publication_id"]])
        self.assertEqual(Publication.list_receipts(self.root, policy=self.policy)["total"], 1)
        self.assertNotIn(first["publication_id"], self.ids())

    def test_publication_continues_above_one_scan_budget_with_live_pins(self):
        self.policy = EvidenceBounds(record_limit=2)
        pinned = []
        for number in (1, 2):
            receipt = self.record(number)
            wait = {"kind": "ci", "publication_id": receipt["publication_id"],
                    "checks": ["unit"]}
            self.block(f"live-wait-{number}", wait)
            pinned.append(receipt)
        newest = self.record(3)
        live = [*pinned, newest]
        # Two live pins already fill the scan budget, yet the third receipt
        # commits without retiring either pin.
        self.assertEqual(self.ids(), {receipt["publication_id"] for receipt in live})
        for number, receipt in enumerate(live, 1):
            code_digest = f"{number + 1000:064x}"
            self.assertEqual(
                Publication.receipt_for_key(self.root, BRANCH, code_digest,
                                            policy=self.policy),
                receipt["publication_id"])
        for receipt in pinned:
            self.assertEqual(Publication.read_receipt(self.root, receipt["publication_id"]),
                             receipt)
        self.assertEqual(len(self.index()["entries"]), 3)

    def test_retained_snapshot_digest_pins_a_receipt_on_any_branch(self):
        digest = self.project.snapshots.get()["code_digest"]
        pinned = self.record(1, code=digest, branch="other")
        middle = self.record(2)
        also_pinned = self.record(3, code=digest, branch=BRANCH)
        newest = self.record(4)
        self.assertEqual(self.ids(), {pinned["publication_id"],
                                      also_pinned["publication_id"],
                                      newest["publication_id"]})
        self.assertNotIn(middle["publication_id"], self.ids())

    def test_retired_publication_wait_pins_history_not_pending_ancestry(self):
        from mizu_development.publication_retention import work_snapshot_roots

        anchor = self.project.snapshots.get()["id"]
        item = self.block("retire", {"kind": "publication_ci", "snapshot_id": anchor,
                                     "checks": ["unit"]})
        self.assertEqual(work_snapshot_roots(self.project),
                         ({anchor}, {item["wait"]["branch"]: {anchor}}, {}, set()))
        self.project.work_items.transition(item["id"], expected_rev=2, status="dropped",
                                           actor="worker", reason="Retire wait")
        self.assertEqual(work_snapshot_roots(self.project), ({anchor}, {}, {}, set()))

    def test_publication_wait_keeps_legacy_anchor_receipt_after_history_rollover(self):
        snapshots = self.project.snapshots
        snapshots.history_index = 8
        anchor = snapshots.get()
        self.block("legacy-publication-wait", {
            "kind": "publication_ci", "snapshot_id": anchor["id"], "checks": ["unit"]})
        receipt = self.record(1, code=anchor["code_digest"])

        for number in range(8):
            (self.project.workspace / "app.py").write_text(f"revision {number}\n", encoding="utf-8")
            capture = snapshots.capture_files(self.project.workspace)
            child = snapshots.create(capture, goal="Goal", state="State", run=None,
                                     outcome="wait", summary=f"Roll history {number}")
            snapshots.publish(child)
        self.assertNotIn(anchor["id"], snapshots._history_ids())

        newest = self.record(2)  # Runs reference discovery and receipt retirement.
        self.assertIn(receipt["publication_id"], self.ids())
        self.assertIn(newest["publication_id"], self.ids())
        self.assertEqual(Publication.read_receipt(self.root, receipt["publication_id"]), receipt)

    def test_pending_ci_and_publication_waits_pin_their_receipts(self):
        self.policy = EvidenceBounds(record_limit=5)
        pinned = self.record(1)
        self.block("ci-wait", {"kind": "ci", "publication_id": pinned["publication_id"],
                               "checks": ["unit"]})
        other = self.record(2)
        self.record(3)
        self.record(4)
        self.record(5)
        newest = self.record(6)
        self.assertEqual(self.ids(), {pinned["publication_id"], newest["publication_id"]})
        self.assertNotIn(other["publication_id"], self.ids())
        # A publication CI wait pins every receipt of its exact (branch, digest)
        # key, including receipts written after the wait; ambiguity stays
        # visible to strict keyed resolution.
        digest = self.project.snapshots.get()["code_digest"]
        self.block("publication-wait", {"kind": "publication_ci",
                                        "snapshot_id": self.project.snapshots.get()["id"],
                                        "checks": ["unit"]})
        first = self.record(7, code=digest)
        second = self.record(8, code=digest)
        self.record(9)
        self.record(10)
        self.assertEqual(self.ids() & {first["publication_id"], second["publication_id"]},
                         {first["publication_id"], second["publication_id"]})
        # Ambiguous keys still resolve to nothing; collection does not hide
        # the duplicate receipts behind a single arbitrary winner.
        self.assertIsNone(Publication.receipt_for_key(self.root, BRANCH, digest,
                                                      policy=self.policy))

    def test_pending_ci_request_pins_its_exact_receipt(self):
        pinned = self.record(1)
        identity = request_id(pinned["publication_id"], f"{1:040x}", ["ci"])
        CiRequests(self.root).mark_dispatch(identity, {
            **ci_binding(identity, pinned["publication_id"]),
            "sha": f"{1:040x}", "workflows": ["ci"],
            "dispatched_at": "2026-03-01T00:00:00+00:00", "attempt": 1, "covered": []})
        other = self.record(2)
        self.record(3)
        newest = self.record(4)
        self.assertEqual(self.ids(), {pinned["publication_id"], newest["publication_id"]})
        self.assertNotIn(other["publication_id"], self.ids())

    def test_proposal_merged_wait_pins_its_exact_receipt(self):
        self.policy = EvidenceBounds(record_limit=5)
        pinned = self.record(1)

        def normalize(store, value, *, stored=False):
            return {**value,
                    "head": {"repo": "owner/repo", "ref": "refs/heads/" + BRANCH,
                             "sha": pinned["published_sha"]},
                    "base": {"repo": "owner/repo", "ref": "main", "sha": "d" * 40}}

        with patch("mizu_development.proposal_waits.normalize", side_effect=normalize):
            self.block("proposal-wait", {"kind": "proposal_merged",
                                         "proposal_id": "forge:owner/repo#1",
                                         "publication_id": pinned["publication_id"]})
        other = self.record(2)
        for number in (3, 4, 5):
            self.record(number)
        newest = self.record(6)
        self.assertEqual(self.ids(), {pinned["publication_id"], newest["publication_id"]})
        # The stored wait still replays: its exact receipt was never collected.
        self.assertIsNotNone(
            waits.stored(self.project.work_items,
                open_pages.page(self.project.work_items, limit=1, cursor=None)["items"][0]["wait"]))

    def test_invalid_target_cannot_release_promotion_receipts(self):
        target = _target()
        set_project_target(self, target)
        pinned = self.record(1, lineage=_fact(f"{1:040x}"), lineage_target=target)
        path = self.root / "project.toml"
        path.write_text(path.read_text().replace("version = 1", "version = 0"))
        self.record(2)
        self.record(3)
        self.assertIn(pinned["publication_id"], self.ids())

    def test_promotion_candidate_pins_a_bound_lineage_receipt(self):
        target = _target()
        set_project_target(self, target)
        pinned = self.record(1, lineage=_fact(f"{1:040x}"), lineage_target=target)
        other = self.record(2)
        self.record(3)
        newest = self.record(4)
        self.assertEqual(self.ids(), {pinned["publication_id"], newest["publication_id"]})
        self.assertNotIn(other["publication_id"], self.ids())

    def test_newest_per_branch_and_incoming_are_retained(self):
        older = self.record(1, branch="one")
        # All receipts remain branch heads: there is no possible victim.
        with patch.object(CiRequests, "pins_publication", side_effect=AssertionError("CI scan")):
            middle = self.record(2, branch="two")
        incoming = self.record(3, branch="one")
        fourth = self.record(4, branch="three")
        self.assertEqual(self.ids(), {middle["publication_id"], incoming["publication_id"],
                                      fourth["publication_id"]})
        self.assertNotIn(older["publication_id"], self.ids())


    def test_asserted_line_retires_full_payloads_but_keeps_exact_ancestry(self):
        first = self.record(1)
        second = self.record(2, branch_parent=first["publication_id"])
        self.assertEqual(self.ids(), {second["publication_id"]})
        third = self.record(3, branch_parent=second["publication_id"])
        # The compact branch archive preserves every summary and its exact
        # branch_parent assertion while only the newest full receipt remains.
        self.assertEqual(self.ids(), {third["publication_id"]})
        pages, omitted = Publication.branch_pages(
            self.root, EvidenceBounds(record_limit=10))
        self.assertFalse(omitted)
        page = pages[BRANCH]
        head = next(page)
        older, truncated = next(page)
        summaries = [head, *older]
        self.assertFalse(truncated)
        self.assertEqual([row["publication_id"] for row in summaries],
                         [third["publication_id"], second["publication_id"],
                          first["publication_id"]])
        self.assertEqual([row.get("branch_parent") for row in summaries],
                         [second["publication_id"], first["publication_id"], None])

    def test_ci_registration_cannot_race_receipt_retirement(self):
        import mizu_development.publication as module
        self.policy = EvidenceBounds(record_limit=10)
        original_capacity = module.KEY_INDEX_BYTES
        module.KEY_INDEX_BYTES = 1369
        try:
            first = self.record(1)
            second = self.record(2, branch_parent=first["publication_id"])
            original_references = publication_retention._references
            discovery = threading.Event()
            resume = threading.Event()
            checked_request = threading.Event()
            request_started = threading.Event()
            lock_attempted = threading.Event()
            request_ident = [None]
            results = {}

            def pause_discovery(*args):
                discovery.set()
                if not resume.wait(5):
                    raise AssertionError("retention discovery was not released")
                return original_references(*args)

            store = CiRequests(self.root, self.config.ci_requests)
            identity = request_id(first["publication_id"], first["published_sha"], ["ci"])
            marker = {**ci_binding(identity, first["publication_id"]),
                      "sha": first["published_sha"], "workflows": ["ci"],
                      "dispatched_at": "2026-10-20T00:00:00+00:00",
                      "attempt": 1, "covered": []}
            original_reject = CiRequests._reject_retired_publication

            def trace_reject(request_store, publication):
                checked_request.set()
                return original_reject(request_store, publication)

            original_lock = ci_requests.lock

            def trace_lock(path, *args, **kwargs):
                if (threading.get_ident() == request_ident[0]
                        and Path(path) == store.lock):
                    lock_attempted.set()
                return original_lock(path, *args, **kwargs)

            def write_new_head():
                try:
                    results["head"] = self.record(
                        3, branch_parent=second["publication_id"])
                except Exception as exc:  # captured for assertion in the test thread
                    results["head_error"] = exc

            def request_old_head():
                request_ident[0] = threading.get_ident()
                request_started.set()
                try:
                    store.mark_workflows([marker])
                    results["request"] = "accepted"
                except Denied:
                    results["request"] = "retired"

            with patch.object(publication_retention, "_references", side_effect=pause_discovery), \
                    patch.object(CiRequests, "_reject_retired_publication", trace_reject), \
                    patch.object(ci_requests, "lock", trace_lock):
                writer = threading.Thread(target=write_new_head)
                writer.start()
                self.assertTrue(discovery.wait(3))
                requester = threading.Thread(target=request_old_head)
                requester.start()
                self.assertTrue(request_started.wait(3))
                try:
                    self.assertTrue(lock_attempted.wait(3))
                    # Collection holds ci-requests.lock across this pause. The
                    # request cannot pass its in-lock retirement check yet.
                    self.assertFalse(checked_request.is_set())
                finally:
                    resume.set()
                writer.join(5)
                requester.join(5)
                self.assertFalse(writer.is_alive())
                self.assertFalse(requester.is_alive())
            self.assertNotIn("head_error", results)
            self.assertEqual(results["request"], "retired")
            self.assertNotIn(first["publication_id"], self.ids())
            self.assertEqual(self.ids(), {results["head"]["publication_id"]})
        finally:
            resume.set()
            module.KEY_INDEX_BYTES = original_capacity

    def test_forward_chain_continues_past_the_old_key_index_capacity(self):
        import mizu_development.publication as module
        self.policy = EvidenceBounds(record_limit=10)
        original = module.KEY_INDEX_BYTES
        # The former 1,369-byte bound held only two linked full receipts.
        module.KEY_INDEX_BYTES = 1369
        try:
            records = [self.record(1)]
            for number in range(2, 16):
                records.append(self.record(
                    number, branch_parent=records[-1]["publication_id"]))
            self.assertEqual(self.ids(), {records[-1]["publication_id"]})
            index = self.index()
            self.assertEqual(len(index["entries"]), 1)
        finally:
            module.KEY_INDEX_BYTES = original
        archive, = (self.index_path.parent / "branches").glob("*.jsonl")
        self.assertNotIn(b"\r", archive.read_bytes())
        pages, _ = Publication.branch_pages(
            self.root, EvidenceBounds(name_processing_limit=100, record_limit=100))
        page = pages[BRANCH]
        head = next(page)
        older, truncated = next(page)
        summaries = [head, *older]
        self.assertFalse(truncated)
        self.assertEqual([row["publication_id"] for row in summaries],
                         [record["publication_id"] for record in reversed(records)])
        for newer, older_record in zip(summaries, summaries[1:]):
            self.assertEqual(newer["branch_parent"], older_record["publication_id"])

    def test_live_reference_pins_full_receipt_on_a_retired_line(self):
        self.policy = EvidenceBounds(record_limit=10)
        first = self.record(1)
        self.block("line-pin", {"kind": "ci", "publication_id": first["publication_id"],
                                "checks": ["unit"]})
        second = self.record(2, branch_parent=first["publication_id"])
        third = self.record(3, branch_parent=second["publication_id"])
        fourth = self.record(4, branch_parent=third["publication_id"])
        # The wait pins the first full receipt; its unreferenced descendants
        # retain only their archive witnesses while exact lineage stays whole.
        self.assertEqual(self.ids(), {first["publication_id"], fourth["publication_id"]})
        self.assertEqual(Publication.read_receipt(self.root, first["publication_id"]), first)
        pages, _ = Publication.branch_pages(self.root, self.policy)
        page = pages[BRANCH]
        head = next(page)
        rows = [head, *next(page)[0]]
        self.assertEqual([row["publication_id"] for row in rows],
                         [fourth["publication_id"], third["publication_id"],
                          second["publication_id"], first["publication_id"]])

    def test_complete_lines_keeps_archived_predecessor_in_the_line(self):
        first = self.record(1)
        second = self.record(2)
        self.assertEqual(self.ids(), {second["publication_id"]})
        report = Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        self.assertTrue(report["applied"])
        self.assertEqual(report["branches"][0]["receipts"], 2)
        self.assertEqual(report["branches"][0]["line_starts"], 1)
        # Backfilling lineage must not alter the receipt pinned by proofs.
        self.assertEqual(Publication.read_receipt(self.root, second["publication_id"]), second)
        pages, _ = Publication.branch_pages(
            self.root, EvidenceBounds(record_limit=10))
        page = pages[BRANCH]
        head = next(page)
        rows = [head, *next(page)[0]]
        self.assertEqual([row.get("branch_parent") for row in rows],
                         [first["publication_id"], None])

    def test_line_assertion_refuses_a_different_receipt_digest(self):
        self.record(1)
        second = self.record(2)
        Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        assertion = (self.index_path.parent / "branch-line-assertions"
                     / f"{second['publication_id']}.json")
        record = json.loads(assertion.read_bytes())
        record["receipt_sha256"] = "0" * 64
        payload = {key: value for key, value in record.items() if key != "checksum"}
        record["checksum"] = digest(canonical(payload))
        assertion.write_bytes(canonical(record))

        pages, _ = Publication.branch_pages(self.root, EvidenceBounds(record_limit=10))
        with self.assertRaisesRegex(Denied, "disagrees with receipt"):
            next(pages[BRANCH])

    def test_partial_line_completion_is_readable_and_retryable_across_branches(self):
        first = self.record(1, branch="one")
        self.record(2, branch="two")
        write_assertion = Publication._write_line_assertion
        calls = 0

        def interrupt_after_first(store, entry, parent):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError("interrupted line completion")
            return write_assertion(store, entry, parent)

        with patch.object(Publication, "_write_line_assertion",
                          side_effect=interrupt_after_first):
            with self.assertRaisesRegex(OSError, "interrupted line completion"):
                Publication.complete_lines(
                    self.root, "/nonexistent",
                    contains=lambda older, newer: True, apply=True)

        pages, _ = Publication.branch_pages(self.root, EvidenceBounds(record_limit=10))
        heads = {branch: next(page) for branch, page in pages.items()}
        self.assertIsNone(heads["one"]["branch_parent"])
        self.assertNotIn("branch_parent", heads["two"])

        # A normal history append remains safe while the independent assertion
        # files are only partially populated.
        self.record(3, branch="one", branch_parent=first["publication_id"])
        report = Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        self.assertTrue(report["applied"])
        pages, _ = Publication.branch_pages(self.root, EvidenceBounds(record_limit=10))
        heads = {branch: next(page) for branch, page in pages.items()}
        self.assertEqual(heads["one"]["branch_parent"], first["publication_id"])
        self.assertIsNone(heads["two"]["branch_parent"])

    def test_reexposed_receipt_drops_assertion_bound_to_retired_bytes(self):
        first = self.record(1)
        self.record(2)
        Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        assertion = (self.index_path.parent / "branch-line-assertions"
                     / f"{first['publication_id']}.json")
        self.assertTrue(assertion.exists())
        self.assertNotIn(first["publication_id"], self.ids())

        reexposed = self.record(1)
        self.assertEqual(reexposed["publication_id"], first["publication_id"])
        self.assertFalse(assertion.exists())
        self.assertEqual(Publication.read_receipt(self.root, reexposed["publication_id"]),
                         reexposed)

    def test_byte_identical_reexposure_preserves_its_line_assertion(self):
        first = self.record(1)
        self.record(2)
        Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        assertion = (self.index_path.parent / "branch-line-assertions"
                     / f"{first['publication_id']}.json")
        original = json.loads(assertion.read_bytes())
        with patch("mizu_development.publication.now", return_value=first["recorded_at"]):
            reexposed = self.record(1)
        self.assertEqual(reexposed, first)
        self.assertTrue(assertion.exists())
        self.assertEqual(json.loads(assertion.read_bytes()), original)
        self.assertIsNone(Publication._retired_entry_on_disk(self.root,
                                                              first["publication_id"]))
        self.assertEqual(Publication.read_receipt(self.root, first["publication_id"]), first)

    def test_reexposure_keeps_retired_assertion_until_index_retry(self):
        first = self.record(1)
        self.record(2)
        Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        publication_id = first["publication_id"]
        assertion = (self.index_path.parent / "branch-line-assertions"
                     / f"{publication_id}.json")
        self.assertTrue(assertion.exists())
        write_index = Publication._write_key_index

        def interrupt(store, value, plan=None, *, refresh=False, history_transition=None):
            if any(entry["publication_id"] == publication_id for entry in value["entries"]):
                raise OSError("interrupted replacement index")
            return write_index(store, value, plan, refresh=refresh,
                               history_transition=history_transition)

        with patch.object(Publication, "_write_key_index", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "interrupted replacement index"):
                self.record(1)
        self.assertTrue(assertion.exists())
        self.assertIsNotNone(Publication._retired_entry_on_disk(self.root, publication_id))

        replacement = self.record(1)
        self.assertEqual(Publication.read_receipt(self.root, publication_id), replacement)
        self.assertFalse(assertion.exists())
        self.assertIsNone(Publication._retired_entry_on_disk(self.root, publication_id))
        self.record(3)  # resolve the still-durable create-pending proof
        self.assertFalse((self.index_path.parent / "create-pending.json").exists())

    def _interrupt_reexposure_after_archive_replacement(self):
        first = self.record(1)
        self.record(2)
        Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        publication_id = first["publication_id"]
        archive = (self.index_path.parent / "branches"
                   / f"{digest(canonical({'branch': BRANCH}))}.jsonl")
        previous_archive = archive.read_bytes()
        original_write_json = mizu.fs.write_json

        def interrupt_index(path, value, *args, **kwargs):
            if Path(path) == self.index_path:
                raise OSError("interrupted replacement index")
            return original_write_json(path, value, *args, **kwargs)

        with patch("mizu_development.publication.write_json", side_effect=interrupt_index):
            with self.assertRaisesRegex(OSError, "interrupted replacement index"):
                self.record(1)
        self.assertNotEqual(archive.read_bytes(), previous_archive)
        self.assertTrue((self.index_path.parent / "create-pending.json").exists())
        return publication_id, archive

    def test_reexposure_retry_finishes_after_retirement_cleanup(self):
        first = self.record(1)
        self.record(2)
        Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        assertion = (self.index_path.parent / "branch-line-assertions"
                     / f"{first['publication_id']}.json")
        retired = self.index_path.parent / "retired" / f"{first['publication_id']}.json"
        import mizu_development.publication as module
        clear_pending = module._clear_create_pending

        def interrupt(store, publication_id):
            if publication_id == first["publication_id"]:
                raise OSError("interrupted pending cleanup")
            return clear_pending(store, publication_id)

        with patch("mizu_development.publication._clear_create_pending", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "interrupted pending cleanup"):
                self.record(1)
        committed = Publication.read_receipt(self.root, first["publication_id"])
        self.assertFalse(retired.exists())
        self.assertFalse(assertion.exists())
        self.assertTrue((self.index_path.parent / "create-pending.json").exists())
        self.assertEqual(self.record(1), committed)
        self.assertFalse((self.index_path.parent / "create-pending.json").exists())
        self.assertIsNone(Publication._retired_entry_on_disk(self.root,
                                                              first["publication_id"]))

    def test_reexposure_replays_after_archive_replacement_before_index_commit(self):
        publication_id, _ = self._interrupt_reexposure_after_archive_replacement()
        replayed = self.record(1)
        self.assertEqual(replayed["publication_id"], publication_id)
        self.assertFalse((self.index_path.parent / "create-pending.json").exists())
        self.assertIsNone(Publication._retired_entry_on_disk(self.root, publication_id))
        report = Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        self.assertTrue(report["applied"])

    def test_complete_lines_recovers_reexposure_after_archive_replacement(self):
        publication_id, _ = self._interrupt_reexposure_after_archive_replacement()
        report = Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        self.assertTrue(report["applied"])
        self.assertFalse((self.index_path.parent / "create-pending.json").exists())
        self.assertIsNone(Publication._retired_entry_on_disk(self.root, publication_id))
        self.assertEqual(self.record(1)["publication_id"], publication_id)

    def test_reexposure_rejects_an_unrelated_archive_change(self):
        publication_id, archive = self._interrupt_reexposure_after_archive_replacement()
        rows = [json.loads(line) for line in archive.read_bytes().splitlines()]
        unrelated = next(row for row in rows if row["publication_id"] != publication_id)
        unrelated["approval"] = "unrelated-change"
        archive.write_bytes(b"".join(map(canonical, rows)))
        with self.assertRaisesRegex(Denied, "Missing or invalid publication branch history"):
            self.record(1)
        self.assertTrue((self.index_path.parent / "create-pending.json").exists())
        self.assertEqual(next(row for row in
                              (json.loads(line) for line in archive.read_bytes().splitlines())
                              if row["publication_id"] != publication_id)["approval"],
                         "unrelated-change")

    def test_reexposure_cleanup_failure_keeps_new_history_readable(self):
        first = self.record(1)
        self.record(2)
        Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        publication_id = first["publication_id"]
        assertion = (self.index_path.parent / "branch-line-assertions"
                     / f"{publication_id}.json")
        self.assertTrue(assertion.exists())

        with patch.object(Publication, "_finish_reexposure",
                          side_effect=OSError("interrupted assertion cleanup")):
            with self.assertRaisesRegex(OSError, "interrupted assertion cleanup"):
                self.record(1)
        self.assertTrue(assertion.exists())
        pages, _ = Publication.branch_pages(self.root, EvidenceBounds(record_limit=10))
        head = next(pages[BRANCH])
        self.assertEqual(head["publication_id"], publication_id)
        with self.assertRaisesRegex(Denied, "must be replayed"):
            self.record(3)
        Publication.complete_lines(
            self.root, "/nonexistent", contains=lambda older, newer: True, apply=True)
        current = Publication.read_receipt(self.root, publication_id)
        self.assertEqual(current["publication_id"], publication_id)
        current_sha = digest((self.directory / f"{publication_id}.external.json").read_bytes())
        self.assertEqual(json.loads(assertion.read_bytes())["receipt_sha256"], current_sha)

        self.record(1)
        self.assertTrue(assertion.exists())
        self.assertEqual(json.loads(assertion.read_bytes())["receipt_sha256"], current_sha)
        self.assertIsNone(Publication._retired_entry_on_disk(self.root, publication_id))
        self.record(3)  # the completed replay releases the pending writer gate
        self.assertFalse((self.index_path.parent / "create-pending.json").exists())

    def test_corrupt_archive_fails_closed_without_erasing_history(self):
        first = self.record(1)
        second = self.record(2, branch_parent=first["publication_id"])
        directory = self.root / "evidence" / KEY_INDEX_DIR / "branches"
        archive = directory / (digest(canonical({"branch": BRANCH})) + ".jsonl")
        original = archive.read_bytes()
        archive.write_bytes(b"{corrupt")
        with self.assertRaises(Denied):
            pages, _ = Publication.branch_pages(self.root, self.policy)
            next(pages[BRANCH])
        with self.assertRaises(Denied):
            self.record(3, branch_parent=second["publication_id"])
        self.assertEqual(archive.read_bytes(), b"{corrupt")
        self.assertEqual(self.ids(), {second["publication_id"]})
        archive.write_bytes(original)

    def test_missing_archive_with_retired_history_fails_closed(self):
        first = self.record(1)
        second = self.record(2, branch_parent=first["publication_id"])
        directory = self.root / "evidence" / KEY_INDEX_DIR / "branches"
        archive = directory / (digest(canonical({"branch": BRANCH})) + ".jsonl")
        # With an unreferenced ancestor already retired, losing its summary
        # cannot be repaired from live receipts and must fail closed.
        archive.unlink()
        with self.assertRaises(Denied):
            self.record(3, branch_parent=second["publication_id"])
        self.assertEqual(self.ids(), {second["publication_id"]})

    def test_missing_heads_and_archive_cannot_hide_retired_receipts(self):
        first = self.record(1)
        second = self.record(2, branch_parent=first["publication_id"])
        directory = self.root / "evidence" / KEY_INDEX_DIR
        archive = directory / "branches" / (digest(canonical({"branch": BRANCH})) + ".jsonl")
        archive.unlink()
        (directory / "branch-heads.json").unlink()
        with self.assertRaisesRegex(Denied, "retired receipts"):
            self.record(3, branch_parent=second["publication_id"])
        self.assertEqual(self.ids(), {second["publication_id"]})

    def test_missing_archive_rebuilds_from_live_full_receipts(self):
        with patch("mizu_development.publication_retention.collect", return_value=None):
            first = self.record(1)
            second = self.record(2, branch_parent=first["publication_id"])
        directory = self.root / "evidence" / KEY_INDEX_DIR / "branches"
        archive = directory / (digest(canonical({"branch": BRANCH})) + ".jsonl")
        archive.unlink()
        third = self.record(3, branch_parent=second["publication_id"])
        self.assertEqual(self.ids(), {third["publication_id"]})
        pages, _ = Publication.branch_pages(
            self.root, EvidenceBounds(record_limit=10))
        page = pages[BRANCH]
        head = next(page)
        rows = [head, *next(page)[0]]
        self.assertEqual([row["publication_id"] for row in rows],
                         [third["publication_id"], second["publication_id"],
                          first["publication_id"]])
        self.assertEqual(rows[0]["branch_parent"], second["publication_id"])
        self.assertEqual(rows[1]["branch_parent"], first["publication_id"])


class FailureTests(RetentionFixture):
    def test_uncertain_reference_discovery_pins_every_candidate_and_still_commits(self):
        self.policy = EvidenceBounds(record_limit=1)
        records = [self.record(number) for number in range(1, 4)]
        # Ordinary writes retire each unreferenced predecessor.
        self.assertEqual(self.ids(), {records[-1]["publication_id"]})
        CiRequests(self.root)._reserve_path(records[-1]["publication_id"]).write_bytes(b"{}")
        fourth = self.record(4)
        # Discovery is uncertain, so every candidate still live at the fourth
        # write is pinned. The narrow record budget bounds discovery scans,
        # not the live inventory, so the write commits and both remain.
        live = [records[-1], fourth]
        self.assertEqual(self.ids(), {receipt["publication_id"] for receipt in live})
        self.assertEqual({entry["publication_id"] for entry in self.index()["entries"]},
                         self.ids())
        for number in (3, 4):
            self.assertEqual(
                Publication.receipt_for_key(self.root, BRANCH, f"{number + 1000:064x}",
                                            policy=self.policy),
                (records[-1] if number == 3 else fourth)["publication_id"])

    def test_seek_retire_failure_cannot_abort_receipt_collection(self):
        first = self.record(1)
        seek = CiRequests(self.root)._seek_path(first["publication_id"])
        real_unlink = Path.unlink

        def unlink(path, *args, **kwargs):
            if path == seek:
                raise OSError("seek unlink refused")
            return real_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", unlink):
            second = self.record(2)
        self.assertEqual(self.ids(), {second["publication_id"]})
        self.assertEqual({entry["publication_id"] for entry in self.index()["entries"]},
                         self.ids())
        self.assertTrue(seek.exists())
        # A refused best-effort proof unlink must not disturb the receipt or
        # the surviving publication's first-lookup path.
        store = CiRequests(self.root)
        self.assertEqual(store._seek_read(second["publication_id"]), ([], False))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            page = store.matching([second["publication_id"]], not_before=dt.date(2026, 3, 1))
        self.assertEqual(page, {"items": [], "incomplete": False})

    def test_transient_seek_retire_failure_is_retried_on_next_clean_write(self):
        first = self.record(1)
        store = CiRequests(self.root)
        seek = store._seek_path(first["publication_id"])
        witness = store._seek_pending_path()
        real_unlink = Path.unlink

        def unlink(path, *args, **kwargs):
            if path == seek:
                raise OSError("seek unlink refused")
            return real_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", unlink):
            second = self.record(2)
        # The collection committed despite the transient best-effort failure.
        self.assertEqual(self.ids(), {second["publication_id"]})
        self.assertEqual({entry["publication_id"] for entry in self.index()["entries"]},
                         self.ids())
        self.assertTrue(seek.exists())
        self.assertEqual(json.loads(witness.read_text(encoding="utf-8"))["pending"],
                         [first["publication_id"]])
        # The surviving receipt still takes the durable first-lookup path.
        self.assertEqual(store._seek_read(second["publication_id"]), ([], False))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            page = store.matching([second["publication_id"]],
                                  not_before=dt.date(2026, 3, 1))
        self.assertEqual(page, {"items": [], "incomplete": False})

        # The NEXT clean write, with the injection gone, finishes the retirement.
        third = self.record(3)
        self.assertFalse(seek.exists())
        self.assertFalse(witness.exists())
        self.assertEqual(self.ids(), {third["publication_id"]})
        self.assertEqual(store._seek_read(third["publication_id"]), ([], False))
        with patch.object(store, "_rows", side_effect=AssertionError("shared scan used")):
            page = store.matching([third["publication_id"]],
                                  not_before=dt.date(2026, 3, 1))
        self.assertEqual(page, {"items": [], "incomplete": False})

    def test_pending_witness_does_not_interfere_with_strict_listing(self):
        first = self.record(1)
        store = CiRequests(self.root)
        seek = store._seek_path(first["publication_id"])
        real_unlink = Path.unlink

        def unlink(path, *args, **kwargs):
            if path == seek:
                raise OSError("seek unlink refused")
            return real_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", unlink):
            self.record(2)
        witness = store._seek_pending_path()
        self.assertEqual(witness.parent, store.root / ci_requests.SEEK_DIR)
        self.assertNotIn(ci_requests.SEEK_RETIRE,
                         {path.name for path in store.root.iterdir()})
        target = "9" * 64
        identity = request_id(target, "a" * 40, ["ci"])
        with self.assertRaisesRegex(Denied, "Missing CI request seek proof"):
            store.mark_dispatch(identity, {
                **ci_binding(identity, target), "sha": "a" * 40,
                "workflows": ["ci"], "dispatched_at": "2026-03-01T00:00:00+00:00",
                "attempt": 1, "covered": []})
        rows, incomplete = store._rows(strict=True)
        self.assertFalse(incomplete)
        self.assertEqual({row["request_id"] for row in rows}, set())

    def test_malformed_and_over_bound_witnesses_are_never_overwritten_or_claimed(self):
        store = CiRequests(self.root, policy=EvidenceBounds(record_limit=2))
        target = "a" * 64
        proof = store._seek_path(target)
        witness = store._seek_pending_path()
        mizu.fs.mkdir(proof.parent)
        raw_cases = [
            b"not json",
            canonical({"version": 1, "pending": [target, "bad"]}),
            canonical({"version": 1, "pending": [target, target]}),
            canonical({"version": 1, "pending": [target] * 3}),
        ]
        big_store = CiRequests(self.root, policy=EvidenceBounds(record_limit=2000))
        over_bound = canonical({"version": 1,
                                "pending": [f"{number:064x}" for number in range(1000)]})
        self.assertGreater(len(over_bound), ci_requests.SEEK_BYTES)
        real_unlink = Path.unlink

        def unlink(path, *args, **kwargs):
            if path == proof:
                raise OSError("seek unlink refused")
            return real_unlink(path, *args, **kwargs)

        for raw in [*raw_cases, over_bound]:
            with self.subTest(raw=raw[:40]):
                witness.write_bytes(raw)
                mizu.fs.write_json(proof, store._seek_preflight(target, []))
                with patch.object(Path, "unlink", unlink):
                    store._seek_retire(target)
                self.assertEqual(witness.read_bytes(), raw)
                self.assertTrue(proof.exists())
                self.assertEqual(big_store.retry_retire_pending(), 0)
                self.assertEqual(witness.read_bytes(), raw)
                self.assertTrue(proof.exists())

    def test_retry_keeps_witness_for_still_failing_proofs(self):
        store = CiRequests(self.root)
        good, bad = "1" * 64, "2" * 64
        mizu.fs.mkdir(store.root / ci_requests.SEEK_DIR)
        for value in (good, bad):
            mizu.fs.write_json(store._seek_path(value),
                               store._seek_preflight(value, []))
        mizu.fs.write_json(store._seek_pending_path(),
                           {"version": 1, "pending": [good, bad]})
        real_unlink = Path.unlink

        def unlink(path, *args, **kwargs):
            if path == store._seek_path(bad):
                raise OSError("seek unlink still refused")
            return real_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", unlink):
            self.assertEqual(store.retry_retire_pending(), 1)
        self.assertFalse(store._seek_path(good).exists())
        self.assertTrue(store._seek_path(bad).exists())
        witness = store._seek_pending_path()
        self.assertEqual(json.loads(witness.read_text(encoding="utf-8"))["pending"], [bad])
        self.assertEqual(store.retry_retire_pending(), 1)
        self.assertFalse(store._seek_path(bad).exists())
        self.assertFalse(witness.exists())

    def test_retire_refuses_invalid_publication_ids(self):
        store = CiRequests(self.root)
        for invalid in ("not-hex", "a" * 63, "A" * 64, "", None, 123):
            with self.subTest(invalid=invalid):
                with self.assertRaises(Denied):
                    store._seek_retire(invalid)
        self.assertFalse(store._seek_pending_path().exists())

    def test_receipt_unlink_failure_retires_already_unlinked_victim_proofs(self):
        first = self.record(1)
        # Defer collection until all three victims are present.
        journal = CiRequests(self.root)._reserve_path(first["publication_id"])
        journal.write_bytes(b"{}")
        second = self.record(2)
        third = self.record(3)
        journal.unlink()
        for record in (first, second, third):
            self.assertIn(record["publication_id"] + ".json", self.seek_ids())

        failing = self.directory / (second["publication_id"] + ".external.json")
        real_unlink = Path.unlink

        def unlink(path, *args, **kwargs):
            if path == failing:
                raise OSError("receipt unlink refused")
            return real_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", unlink):
            fourth = self.record(4)
        self.assertEqual(self.ids(), {second["publication_id"],
                                      third["publication_id"],
                                      fourth["publication_id"]})
        # The first victim was unlinked before the failure; its proof must be
        # retired on the abort branch, while surviving receipts keep theirs.
        self.assertNotIn(first["publication_id"] + ".json", self.seek_ids())
        self.assertEqual(self.seek_ids(), {record["publication_id"] + ".json"
                                           for record in (second, third, fourth)})
        # A partial collection cannot stamp a vanished receipt back into the index.
        self.assertEqual({entry["publication_id"] for entry in self.index()["entries"]},
                         self.ids())
        fifth = self.record(5)
        self.assertNotIn(first["publication_id"] + ".json", self.seek_ids())
        sixth = self.record(6)
        self.assertEqual(self.ids(), {sixth["publication_id"]})
        self.assertFalse({record["publication_id"] + ".json"
                          for record in (first, second, third, fourth, fifth)}
                         & self.seek_ids())
        self.assertEqual(self.seek_ids(), {sixth["publication_id"] + ".json"})
        self.assertEqual({entry["publication_id"] for entry in self.index()["entries"]},
                         self.ids())

    def test_interrupted_history_append_recovers_the_exact_pending_receipt(self):
        first = self.record(1)
        archive, = (self.index_path.parent / "branches").glob("*.jsonl")

        def interrupted(path, row):
            with path.open("ab") as stream:
                stream.write(canonical(row)[:40])
            raise OSError("torn append")

        with patch.object(Publication, "_append_branch_history", side_effect=interrupted):
            with self.assertRaisesRegex(OSError, "torn append"):
                self.record(2, branch_parent=first["publication_id"])
        second = json.loads((self.index_path.parent / "create-pending.json").read_bytes())
        third = self.record(3, branch_parent=second["publication_id"])
        rows = [json.loads(line) for line in archive.read_bytes().splitlines()]
        self.assertEqual([row["publication_id"] for row in rows],
                         [first["publication_id"], second["publication_id"],
                          third["publication_id"]])
        self.assertEqual(self.ids(), {entry["publication_id"] for entry in self.index()["entries"]})
        self.assertFalse((self.index_path.parent / "create-pending.json").exists())

    def test_crash_between_unlink_and_index_commit_repairs_at_the_next_write(self):
        first = self.record(1)
        (self.directory / (first["publication_id"] + ".external.json")).unlink()
        # The index still names a removed receipt; the next writer rebuilds it.
        newest = self.record(2)
        index = self.index()
        self.assertEqual(self.ids(),
                         {entry["publication_id"] for entry in index["entries"]})
        self.assertNotIn(first["publication_id"], self.ids())
        # The writer repairs the stale index from names it already reads; the
        # vanished receipt's creation-time proof is retired in the same pass.
        self.assertNotIn(first["publication_id"] + ".json", self.seek_ids())
        self.assertEqual(self.seek_ids(), {newest["publication_id"] + ".json"})
        self.assertIsNone(Publication.receipt_for_key(
            self.root, BRANCH, f"{1001:064x}", policy=self.policy))
        self.assertEqual(Publication.receipt_for_key(
            self.root, BRANCH, f"{1002:064x}", policy=self.policy), newest["publication_id"])

    def test_write_refusal_names_the_name_processing_bound(self):
        self.record(1)
        names = [f"{number:064x}.external.json" for number in range(4)]
        with patch("mizu_development.publication.os.listdir", return_value=names):
            with self.assertRaisesRegex(Denied, "publication_evidence.name_processing_limit"):
                self.record(2, policy=EvidenceBounds(name_processing_limit=3))
        self.assertEqual(len(self.ids()), 1)  # no receipt committed by the refusal

    def test_corrupt_candidate_is_pinned_and_keyed_lookup_fails_closed(self):
        first = self.record(1)
        path = self.directory / (first["publication_id"] + ".external.json")
        path.write_bytes(b"{}")
        self.record(2)
        self.assertTrue(path.exists())  # never a deletion victim
        with self.assertRaises(Denied):
            Publication.receipt_for_key(self.root, BRANCH, f"{1001:064x}",
                                        policy=self.policy)
        with self.assertRaises(Denied):
            Publication.list_receipts(self.root, strict=True, policy=self.policy)

    def test_rebuild_bounds_name_the_real_setting(self):
        store = Publication._receipt_store(self.root)
        with patch("mizu_development.publication.os.listdir", return_value=["x", "y", "z"]):
            with self.assertRaisesRegex(Denied, "publication_evidence.name_processing_limit"):
                Publication._build_key_index(
                    store, EvidenceBounds(name_processing_limit=2, record_limit=3))
        names = [f"{i:064x}.external.json" for i in range(2)]
        with patch("mizu_development.publication.os.listdir", return_value=names):
            rebuilt = Publication._build_key_index(
                store, EvidenceBounds(name_processing_limit=10, record_limit=1))
        # The narrow record budget is a scan budget: directory names are
        # already bounded by name_processing_limit, and missing receipt bytes
        # mark the rebuild incomplete rather than refusing it.
        self.assertTrue(rebuilt["incomplete"])
        self.assertEqual(rebuilt["entries"], [])

    def test_refusal_after_collection_never_names_unlinked_or_incoming(self):
        # Two short-branch receipts fit the byte bound; a third with a long
        # branch name does not, even after collection removes the older one.
        import mizu_development.publication as module

        first = self.record(1)
        second = self.record(2)
        original = module.KEY_INDEX_BYTES
        module.KEY_INDEX_BYTES = len(self.index_path.read_bytes()) + 8
        try:
            with self.assertRaisesRegex(Denied, "KEY_INDEX_BYTES"):
                self.record(3, branch="b" * 200)
        finally:
            module.KEY_INDEX_BYTES = original
        # The earlier receipt was already retired on an ordinary write. The
        # collection below cannot free a byte bound that the remaining live
        # receipt and the long-branch incoming one still exceed, so nothing is
        # unlinked and the refused index names exactly the receipts on disk.
        self.assertEqual(self.ids(), {second["publication_id"]})
        self.assertEqual({entry["publication_id"] for entry in self.index()["entries"]},
                         self.ids())

    def test_oversized_record_is_pinned_and_keyed_lookup_fails_closed(self):
        # Snapshot-matched receipts are all pinned, so collection cannot remove
        # the oversized receipt as a victim.
        digest = self.project.snapshots.get()["code_digest"]
        first = self.record(1, code=digest)
        second = self.record(2, code=digest)
        third = self.record(3, code=digest)
        path = self.directory / (first["publication_id"] + ".external.json")
        original = path.read_bytes()
        oversized = b'{"x":"' + b"y" * 20000 + b'"}'
        path.write_bytes(oversized)
        fourth = self.record(4)
        self.assertEqual(path.read_bytes(), oversized)
        # A narrow record budget no longer refuses the write: all four pinned
        # receipts stay live, including the unreadable one.
        self.assertEqual(self.ids(), {receipt["publication_id"]
                                      for receipt in (first, second, third, fourth)})
        self.assertEqual({entry["publication_id"] for entry in self.index()["entries"]},
                         self.ids())
        # The oversized bytes exceed the keyed read bound: resolution refuses
        # them instead of treating the receipt as absent.
        with self.assertRaises((Denied, LimitExceeded)):
            Publication.receipt_for_key(self.root, BRANCH, digest, policy=self.policy)
        path.write_bytes(original)


class IndexFormatTests(RetentionFixture):
    def test_writer_rebuilds_a_malformed_current_index_from_receipts_and_history(self):
        first = self.record(1, branch_parent=None)
        index = self.index()
        index["unexpected"] = True
        self.index_path.write_bytes(canonical(index))

        second = self.record(2, branch_parent=first["publication_id"])

        expected = {first["publication_id"], second["publication_id"]}
        self.assertEqual(self.ids(), expected)
        self.assertEqual({entry["publication_id"] for entry in self.index()["entries"]}, expected)
        archive, = (self.index_path.parent / "branches").glob("*.jsonl")
        self.assertEqual([json.loads(line)["publication_id"]
                          for line in archive.read_bytes().splitlines()],
                         [first["publication_id"], second["publication_id"]])
        heads = json.loads((self.index_path.parent / "branch-heads.json").read_bytes())
        self.assertEqual(heads["schema"], 6)
        self.assertEqual(heads["entries"][0]["publication_id"], second["publication_id"])

    def test_missing_index_with_existing_receipts_is_refused_before_write(self):
        first = self.record(1, branch_parent=None)
        self.index_path.unlink()
        heads_path = self.index_path.parent / "branch-heads.json"
        before_heads = heads_path.read_bytes()

        with self.assertRaisesRegex(ObsoletePublicationKeyIndex, "Missing publication key index"):
            self.record(2, branch_parent=first["publication_id"])

        self.assertEqual(self.ids(), {first["publication_id"]})
        self.assertFalse(self.index_path.exists())
        self.assertEqual(heads_path.read_bytes(), before_heads)

    def test_previous_index_schema_is_refused_without_rewrite(self):
        self.record(1, branch_parent=None)
        index = self.index()
        index["schema"] = 5
        self.index_path.write_bytes(canonical(index))
        heads_path = self.index_path.parent / "branch-heads.json"
        heads = json.loads(heads_path.read_bytes())
        heads.pop("checksum")
        info = self.index_path.lstat()
        heads["index_stat"] = [info.st_ino, info.st_ctime_ns, info.st_mtime_ns, info.st_size]
        heads["checksum"] = digest(canonical(heads))
        heads_path.write_bytes(canonical(heads))
        before = self.index_path.read_bytes()
        with self.assertRaisesRegex(ObsoletePublicationKeyIndex,
                                    "schema 5; expected 6"):
            Publication.list_receipts(self.root, strict=True, policy=self.policy)
        self.assertEqual(self.index_path.read_bytes(), before)

    def test_malformed_index_schema_is_not_an_unsupported_version(self):
        self.record(1, branch_parent=None)
        index = self.index()
        index["schema"] = "6"
        self.index_path.write_bytes(canonical(index))
        before = self.index_path.read_bytes()
        with self.assertRaisesRegex(Denied, "Invalid publication key index"):
            Publication.list_receipts(self.root, strict=True, policy=self.policy)
        self.assertEqual(self.index_path.read_bytes(), before)

    def test_branch_heads_reject_unsupported_schema_before_new_receipt(self):
        self.record(1, branch_parent=None)
        heads_path = self.index_path.parent / "branch-heads.json"
        heads = json.loads(heads_path.read_bytes())
        heads.pop("checksum")
        heads["schema"] = 5
        heads["checksum"] = digest(canonical(heads))
        heads_path.write_bytes(canonical(heads))
        before = heads_path.read_bytes()
        with self.assertRaisesRegex(ObsoletePublicationKeyIndex,
                                    "branch heads schema 5; expected 6"):
            Publication.branch_pages(self.root, self.policy)
        with self.assertRaisesRegex(Denied, "schema 5; expected 6"):
            self.record(2)
        self.assertEqual(self.ids(), {_publication_id(1)})
        self.assertEqual(heads_path.read_bytes(), before)

    def test_branch_heads_reject_unknown_fields_before_new_receipt(self):
        self.record(1, branch_parent=None)
        heads_path = self.index_path.parent / "branch-heads.json"
        heads = json.loads(heads_path.read_bytes())
        heads.pop("checksum")
        heads["unrecognized"] = "value"
        heads["checksum"] = digest(canonical(heads))
        heads_path.write_bytes(canonical(heads))
        before = heads_path.read_bytes()
        with self.assertRaisesRegex(Denied, "Invalid publication branch heads"):
            Publication.branch_pages(self.root, self.policy)
        with self.assertRaisesRegex(Denied, "Invalid publication branch heads"):
            self.record(2)
        self.assertEqual(self.ids(), {_publication_id(1)})
        self.assertEqual(heads_path.read_bytes(), before)


class ConfiguredPolicyTests(RetentionFixture):
    def test_configured_policy_reaches_cli_replay_and_product_write_paths(self):
        self.file.write_text(self.file.read_text(encoding="utf-8")
                             + "\n[publication_evidence]\nrecord_limit = 2\n",
                             encoding="utf-8")
        config = load(self.file)
        self.assertEqual(config.publication_evidence, EvidenceBounds(record_limit=2))
        argv = ["--config", str(self.file), "publication", "record", "sample",
                "--branch", BRANCH, "--published-sha", f"{20:040x}",
                "--code-digest", f"{1020:064x}", "--approval", APPROVAL,
                "--projection-schema", str(PROJECTION["schema"]),
                "--projection-algorithm", PROJECTION["algorithm"],
                "--projection-digest", PROJECTION["digest"], "--line-start"]
        with patch("mizu_development.publication.Publication.record_external",
                   wraps=Publication.record_external) as recorded:
            execute(parser().parse_args(argv))
        self.assertEqual(recorded.call_args.kwargs["policy"], config.publication_evidence)
        self.assertEqual(recorded.call_args.kwargs["queues"], config.queues)

        # An identical replay refreshes the index through the same policy.
        with patch.object(Publication, "_update_key_index",
                          wraps=Publication._update_key_index) as replay:
            self.record(20, code=f"{1020:064x}", policy=config.publication_evidence)
        self.assertEqual(replay.call_args.args[3], config.publication_evidence)


class SequentialTests(RetentionFixture):
    def test_every_waiter_resolves_across_index_collections(self):
        # The property is that every waiter resolves at its own recording,
        # including at the index bound and after earlier receipts are collected.
        # Three full index generations cover those boundaries; the former
        # 2000-record loop repeated the same state and cost minutes in CI.
        # The bound is a per-scan budget, never a lifetime rule.
        bound = 64
        self.policy = EvidenceBounds(record_limit=bound)
        snapshot = self.project.snapshots.get()
        first = None
        for index in range(3 * bound + 2):
            code_digest = f"{index + 1000:064x}"
            record = self.record(index + 1, code=code_digest)
            first = first or record
            wait = {"kind": "publication_ci", "snapshot_id": snapshot["id"],
                    "code_digest": code_digest, "branch": BRANCH, "checks": ["unit"]}
            resolved = ci_waits._resolved(self.project.work_items, wait)
            self.assertIsNotNone(resolved, index)
            self.assertEqual(resolved["publication_id"], record["publication_id"])
            if index == bound - 1:  # collection keeps a live index below the bound
                self.assertEqual(len(self.index()["entries"]), 1)
        index = self.index()
        self.assertLessEqual(len(index["entries"]), self.policy.record_limit)
        self.assertEqual(self.ids(), {entry["publication_id"] for entry in index["entries"]})
        self.assertNotIn(first["publication_id"], self.ids())  # collection really ran


if __name__ == "__main__":
    unittest.main()
