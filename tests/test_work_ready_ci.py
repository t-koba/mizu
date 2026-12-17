"""Core discovery contracts for descendant-bounded publication-CI readiness."""
import hashlib
import unittest

from mizu.fs import canonical
from test_work_ready_object import ReadyQueueCase, VIEW_TIMESTAMP, WORKER, work_ready

BRANCH = "main"
SNAPSHOT = "9" * 64
CODE_DIGEST = "c" * 64
PUBLICATION = "d" * 64
SHA = "a" * 40
WAITER = "wi_" + "f" * 32


def wait_for_ci():
    return {"kind": "publication_ci", "snapshot_id": SNAPSHOT,
            "code_digest": CODE_DIGEST, "branch": BRANCH, "checks": ["build"]}


def descendant_section(wait, candidates):
    return {"work_item": WAITER, "rev": 2, "holder": WORKER,
            "snapshot_id": SNAPSHOT, "code_digest": CODE_DIGEST,
            "branch": BRANCH,
            "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
            "ci_wait_descendants": True, "complete": True, "truncated": False,
            "scan_stopped": False, "cursor": None, "candidates": candidates}


def pending_evidence(wait, candidates):
    return {"snapshot": {"id": SNAPSHOT, "code_digest": CODE_DIGEST},
            "publication_state": "approved_queued", "receipt_matches": 0,
            "publication": None, "status": None, "publication_outcome": None,
            "complete": True, "truncated": False, "scan_stopped": False,
            "cursor": None,
            "descendants": descendant_section(wait, candidates)}


def terminal_evidence(wait, descendants):
    receipt = {"publication_id": PUBLICATION, "branch": BRANCH,
               "published_sha": SHA, "code_digest": CODE_DIGEST}
    status = {"branch": BRANCH, "sha": SHA, "complete": True,
              "truncated": False, "scan_stopped": False, "cursor": None,
              "checks": [{"check": "build", "state": "success", "sha": SHA}]}
    return {"snapshot": {"id": SNAPSHOT, "code_digest": CODE_DIGEST},
            "publication_state": "published", "receipt_matches": 1,
            "publication": receipt, "status": status,
            "publication_outcome": None, "complete": True,
            "truncated": False, "scan_stopped": False, "cursor": None,
            "descendants": descendant_section(wait, descendants)}


class _ObservedList(list):
    def __init__(self, values):
        super().__init__(values)
        self.iterated = False

    def __iter__(self):
        self.iterated = True
        return super().__iter__()


class PublicationCiDescendantBoundsTests(ReadyQueueCase):
    def project(self, wait, evidence, *, calls=None, **kwargs):
        def lookup(request):
            if calls is not None:
                calls.append(request)
            return evidence

        return self.ready(
            self.catalog([{"item": WAITER, "title": "Example", "status": "blocked",
                          "rev": 2, "holder": WORKER, "wait": wait,
                          "created_at": VIEW_TIMESTAMP}]),
            publication_ci_status_lookup=lookup, publication_ci_branch=BRANCH,
            publication_ci_budget=1, ci_wait_descendants=True, **kwargs)

    def test_descendant_budget_is_required_when_enabled(self):
        wait = wait_for_ci()
        evidence = pending_evidence(wait, [])
        with self.assertRaises(work_ready.ConversionError):
            self.project(wait, evidence)
        for bad in (0, -1, "2", 2.0, True):
            with self.subTest(bad=bad):
                with self.assertRaises(work_ready.ConversionError):
                    self.project(wait, evidence,
                                 publication_ci_descendant_budget=bad)

    def test_over_budget_response_is_rejected_before_iteration_and_bound_is_sent(self):
        wait = wait_for_ci()
        candidates = _ObservedList([object(), object()])
        evidence = pending_evidence(wait, candidates)
        calls = []
        page = self.project(wait, evidence, calls=calls,
                            publication_ci_descendant_budget=1)
        self.assertFalse(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 1)
        self.assertEqual(page["items"], [])
        self.assertFalse(candidates.iterated)
        self.assertEqual(len(calls), 1)
        self.assertEqual(set(calls[0]),
                         {"snapshot_id", "code_digest", "branch", "work_item",
                          "rev", "holder", "wait_digest", "ci_wait_descendants",
                          "publication_ci_descendant_budget"})
        self.assertEqual(calls[0]["publication_ci_descendant_budget"], 1)

    def test_verified_descendant_at_exact_candidate_budget_is_due(self):
        wait = wait_for_ci()
        snapshot_id = "b" * 64
        code_digest = "e" * 64
        sha = "b" * 40
        candidate = {
            "snapshot": {"id": snapshot_id, "code_digest": code_digest},
            "ancestry_distance": 1,
            "ancestry_proof": "a" * 64,
            "receipt_matches": 1,
            "publication": {"publication_id": "f" * 64, "branch": BRANCH,
                            "published_sha": sha, "code_digest": code_digest,
                            "snapshot_id": snapshot_id},
            "status": {"branch": BRANCH, "sha": sha, "complete": True,
                       "truncated": False, "scan_stopped": False, "cursor": None,
                       "checks": [{"check": "build", "state": "success", "sha": sha}]},
        }
        evidence = pending_evidence(wait, [candidate])
        calls = []
        page = self.project(wait, evidence, calls=calls,
                            publication_ci_descendant_budget=1)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["unsupported_count"], 0)
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["wait"], wait)
        self.assertEqual(page["items"][0]["status"], "blocked")
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["publication_ci_descendant_budget"], 1)

    def test_exact_terminal_is_due_even_with_over_budget_descendants(self):
        wait = wait_for_ci()
        page = self.project(wait, terminal_evidence(wait, [{}, {}]),
                            publication_ci_descendant_budget=1)
        self.assertTrue(page["coverage_complete"])
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["wait"], wait)
