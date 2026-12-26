"""A requested CI run's sealed conclusion is delivered to its requester once."""
import json

from support import Fixture
from mizu_development.ci_conclusions import (MAX_PENDING, consume_pending, deliverable,
                                 note_pending, read_pending, valid_entry)
from mizu_development.ci_requests import CiRequests, request_id
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu_development.publication import Publication


SHA = "a" * 40


class CiConclusionTests(Fixture):
    def setUp(self):
        super().setUp()
        self.publication = Publication(self.project.root, "e" * 40, "c" * 64, "main", "push",
                                       projection=public_source_identity({}))
        intent, _ = self.publication.prepare("approval", "run")
        self.publication.mark_dispatch()
        self.receipt = self.publication.complete(intent, SHA)

    def record_request(self, conclusion="failure", *, seal=True):
        """Write one dispatched workflow attempt, sealed like the poll seals it."""
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        store = CiRequests(self.project.root, self.config.ci_requests)
        marker = {"request_id": identity, "publication_id": self.receipt["publication_id"],
                  "sha": SHA, "workflows": ["ci"], "attempt": 1, "covered": [],
                  "dispatched_at": "2026-10-20T00:00:00+00:00"}
        store.mark_dispatch(identity, marker)
        record = {key: value for key, value in marker.items() if key != "dispatched_at"}
        record.update(requested_at="2026-10-21T00:00:00+00:00",
                      runs=[{"workflow": "ci", "run_id": "run-1", "head_sha": SHA,
                             "url": "https://ci.invalid/1"}])
        store.record_outcome(identity, record)
        if seal:
            record["terminal"] = {"conclusion": conclusion,
                                  "binding": digest(canonical([record, conclusion]))}
            store._path(identity, "request").write_text(json.dumps(record))
        return identity

    def later(self, sha, branch_parent=None):
        return Publication.record_external(
            self.project.root, branch="main", published_sha=sha, code_digest="c" * 64,
            approval="approval", projection=public_source_identity({}),
            branch_parent=branch_parent)

    def test_conclusion_is_delivered_once_then_consumed(self):
        identity = self.record_request()
        note_pending(self.project, "worker", [identity, identity])
        self.assertEqual(read_pending(self.project, "worker"), [identity])
        rows = deliverable(self.project, self.config, "worker")
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row["request_id"], row["conclusion"], row["workflow"]),
                         (identity, "failure", "ci"))
        self.assertEqual(row["publication_id"], self.receipt["publication_id"])
        self.assertEqual((row["branch"], row["moved"]), ("main", 0))
        self.assertTrue(valid_entry(row))
        consume_pending(self.project, "worker", [row["request_id"]])
        self.assertEqual(read_pending(self.project, "worker"), [])
        self.assertFalse((self.project.root / "vcs-ci-conclusions-worker.json").exists())
        self.assertEqual(deliverable(self.project, self.config, "worker"), [])

    def test_success_is_delivered_like_failure(self):
        identity = self.record_request("success")
        note_pending(self.project, "worker", [identity])
        self.assertEqual([row["conclusion"] for row in
                          deliverable(self.project, self.config, "worker")], ["success"])

    def test_an_unsealed_request_stays_pending_and_is_not_delivered(self):
        identity = self.record_request(seal=False)
        note_pending(self.project, "worker", [identity])
        self.assertEqual(deliverable(self.project, self.config, "worker"), [])
        self.assertEqual(read_pending(self.project, "worker"), [identity])

    def test_moved_counts_later_publications_and_is_unknown_on_a_new_line(self):
        identity = self.record_request()
        note_pending(self.project, "worker", [identity])
        parent = self.receipt["publication_id"]
        # A new publication can carry the very same commit.
        self.later(SHA, branch_parent=parent)
        self.assertEqual(deliverable(self.project, self.config, "worker")[0]["moved"], 1)
        # A rewrite asserts a new line: how far the branch moved is unknown.
        self.later("d" * 40)
        self.assertIsNone(deliverable(self.project, self.config, "worker")[0]["moved"])

    def test_the_pending_record_is_bounded_and_drops_the_oldest(self):
        identities = [f"{index:064x}" for index in range(MAX_PENDING + 2)]
        note_pending(self.project, "worker", identities)
        self.assertEqual(read_pending(self.project, "worker"), identities[-MAX_PENDING:])

    def test_unsafe_requester_records_block_registration_but_not_openings(self):
        path = self.project.root / "vcs-ci-conclusions-worker.json"
        valid = {"version": 1, "pending": ["a" * 64]}
        for raw in ("{", "null", " " * 1024 + json.dumps(valid),
                    json.dumps({**valid, "version": True}),
                    json.dumps({**valid, "pending": ["not-an-identity"]}),
                    json.dumps({**valid, "pending": valid["pending"] * 2})):
            path.write_text(raw)
            with self.assertRaises(Denied):
                note_pending(self.project, "worker", ["b" * 64])
            self.assertEqual(path.read_text(), raw)
            self.assertEqual(deliverable(self.project, self.config, "worker"), [])

    def test_valid_entry_is_the_exact_bounded_schema(self):
        row = {"request_id": "a" * 64, "publication_id": "b" * 64, "sha": SHA,
               "workflow": "ci", "conclusion": "failure", "branch": "main", "moved": None}
        self.assertTrue(valid_entry({**row, "branch": "x/" + "b" * 254}))
        for changes in ({"conclusion": "cancelled"}, {"request_id": "short"},
                        {"extra": 1}, {"moved": -1}, {"workflow": ""}, {"branch": 3},
                        {"workflow": "w" * 129}, {"sha": "short"}, {"branch": "a/../b"}):
            with self.subTest(changes=changes):
                self.assertFalse(valid_entry({**row, **changes}))
