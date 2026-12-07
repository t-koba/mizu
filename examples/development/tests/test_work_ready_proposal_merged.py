"""Exact proposal-merge wait readiness stays read-only and fail-closed."""
import hashlib
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import ConversionError, canonical
    from work_ready import project_ready

WORKER = "role:worker"
OTHER = "role:other"
WAIT_ID = "wi_" + "1" * 32
SECOND_ID = "wi_" + "2" * 32
OPEN_ID = "wi_" + "3" * 32
PUB = "c" * 64
HEAD = {"repo": "acme/widget", "ref": "main", "sha": "a" * 40}
BASE = {"repo": "acme/widget", "ref": "main", "sha": "b" * 40}
SMOKE = "d" * 32


def proposal_wait(**extra):
    wait = {"kind": "proposal_merged", "publication_id": PUB,
            "proposal_id": "pr-17", "head": dict(HEAD), "base": dict(BASE)}
    wait.update(extra)
    return wait


def entry_for(item=WAIT_ID, *, status="blocked", holder=WORKER, wait=None,
              rev=2, created_at="2026-12-07T10:00:00+00:00"):
    view = {"item": item, "status": status, "rev": rev, "title": "Proposal wait",
            "holder": holder, "created_at": created_at}
    if wait is not None:
        view["wait"] = wait
    return {"view": view, "item": item,
            "seed_event": hashlib.sha256(("seed" + item).encode()).hexdigest()[:32],
            "id": hashlib.sha256(("entry" + item).encode()).hexdigest()[:32]}


def catalog_for(entries):
    return {"item_filter": None, "coverage_incomplete": False, "incomplete": [],
            "active": entries, "stale": []}


def merge_record(wait, row):
    subject = {"work_item": row["id"], "rev": row["rev"], "holder": row["holder"]}
    envelope = {"schema": 1,
                "id": f"proposal-wait:{row['id']}:{row['rev']}",
                "kind": "proposal.wait", "created_at": "2026-12-07T10:01:00+00:00",
                "writer": "host.vcs", "subject": subject,
                "payload": {**subject, "kind": "proposal_merged",
                            "trust": "external-untrusted", "wait": wait,
                            "state": "merged"}}
    return {"envelope": envelope,
            "record_digest": hashlib.sha256(canonical(envelope)).hexdigest()}


def evidence_for(wait, row, state="open", **overrides):
    evidence = {"work_item": row["id"], "rev": row["rev"], "holder": row["holder"],
                "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
                "observation_id": "e" * 32,
                "proposal": {"id": wait["proposal_id"], "state": state,
                             "head": dict(wait["head"]), "base": dict(wait["base"])},
                "merge_record": merge_record(wait, row) if state == "merged" else None,
                "complete": True, "truncated": False, "scan_stopped": False,
                "cursor": None}
    evidence.update(overrides)
    return evidence


def ready(entries, lookup=None, **kwargs):
    params = {"role": WORKER, "capacity_limit": 10}
    if lookup is not None:
        params["proposal_merged_status_lookup"] = lookup
    params.update(kwargs)
    return project_ready(catalog_for(entries), **params)


class ProposalMergedReadinessTests(unittest.TestCase):
    def test_explicit_complete_open_observation_is_pending(self):
        wait = proposal_wait(smoke_refs=[SMOKE])
        entry = entry_for(wait=wait)
        row = {"id": WAIT_ID, "rev": 2, "holder": WORKER}
        calls = []

        def lookup(request):
            calls.append(request)
            expected = {"work_item": WAIT_ID, "rev": 2, "holder": WORKER,
                        "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
                        "publication_id": PUB, "proposal_id": "pr-17",
                        "head": HEAD, "base": BASE}
            self.assertEqual(request, expected)
            return evidence_for(wait, row, "open")

        result = ready([entry], lookup, proposal_merged_budget=1)
        self.assertEqual(result["items"], [])
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(len(calls), 1)

    def test_closed_nonmerged_observation_is_pending(self):
        wait = proposal_wait()
        entry = entry_for(wait=wait)
        result = ready([entry], lambda _: evidence_for(wait, {
            "id": WAIT_ID, "rev": 2, "holder": WORKER}, "closed"),
                       proposal_merged_budget=1)
        self.assertEqual(result["items"], [])
        self.assertTrue(result["coverage_complete"])

    def test_exact_host_merge_record_is_due_and_preserves_wait(self):
        wait = proposal_wait(smoke_refs=[SMOKE])
        entry = entry_for(wait=wait)
        row = {"id": WAIT_ID, "rev": 2, "holder": WORKER}
        result = ready([entry], lambda _: evidence_for(wait, row, "merged"),
                       proposal_merged_budget=1)
        self.assertEqual(len(result["items"]), 1)
        self.assertEqual(result["items"][0]["id"], WAIT_ID)
        self.assertEqual(result["items"][0]["status"], "blocked")
        self.assertEqual(result["items"][0]["wait"], wait)
        self.assertTrue(result["coverage_complete"])

    def test_merger_state_without_exact_record_is_unsupported(self):
        wait = proposal_wait()
        entry = entry_for(wait=wait)
        row = {"id": WAIT_ID, "rev": 2, "holder": WORKER}
        result = ready([entry], lambda _: evidence_for(wait, row, "merged", merge_record=None),
                       proposal_merged_budget=1)
        self.assertEqual(result["items"], [])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_stale_or_malformed_evidence_never_promotes(self):
        wait = proposal_wait()
        entry = entry_for(wait=wait)
        row = {"id": WAIT_ID, "rev": 2, "holder": WORKER}
        cases = [
            None,
            evidence_for(wait, row, "open", complete=False),
            evidence_for(wait, row, "open", observation_id="not-an-id"),
            evidence_for(wait, row, "open", proposal={"id": "pr-17", "state": "open",
                                                       "head": BASE, "base": HEAD}),
            evidence_for(wait, row, "open", work_item=SECOND_ID),
            evidence_for(wait, row, "open", wait_digest="0" * 64),
            evidence_for(wait, row, "merged", merge_record={"envelope": {},
                                                              "record_digest": "0" * 64}),
        ]
        for evidence in cases:
            with self.subTest(evidence=evidence):
                result = ready([entry], lambda _, result=evidence: result,
                               proposal_merged_budget=1)
                self.assertEqual(result["items"], [])
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_malformed_wait_is_unsupported_before_lookup_or_budget(self):
        wait = proposal_wait(unexpected=True)
        calls = []
        result = ready([entry_for(wait=wait)], lambda request: calls.append(request),
                       proposal_merged_budget=None)
        self.assertEqual(calls, [])
        self.assertEqual(result["items"], [])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_bad_smoke_refs_are_unsupported_before_lookup(self):
        wait = proposal_wait(smoke_refs=["not-a-reference"])
        calls = []
        result = ready([entry_for(wait=wait)], lambda request: calls.append(request))
        self.assertEqual(calls, [])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_lookup_exception_is_unsupported_not_pending(self):
        wait = proposal_wait()
        result = ready([entry_for(wait=wait)],
                       lambda _: (_ for _ in ()).throw(OSError("unavailable")),
                       proposal_merged_budget=1)
        self.assertEqual(result["items"], [])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_proposal_budget_is_independent_of_ci_budget(self):
        wait = proposal_wait()
        proposal_entry = entry_for(wait=wait)
        ci_id = SECOND_ID
        ci_wait = {"kind": "ci", "publication_id": "f" * 64, "branch": "main",
                   "sha": "9" * 40, "checks": ["build"]}
        ci_entry = entry_for(ci_id, wait=ci_wait,
                             created_at="2026-12-07T10:01:00+00:00")
        proposal_row = {"id": WAIT_ID, "rev": 2, "holder": WORKER}
        calls = []

        def proposal_lookup(request):
            calls.append(("proposal", request["work_item"]))
            return evidence_for(wait, proposal_row, "open")

        def ci_lookup(publication_id):
            calls.append(("ci", publication_id))
            sha = ci_wait["sha"]
            return {"publication": {"publication_id": ci_wait["publication_id"],
                                     "branch": ci_wait["branch"],
                                     "published_sha": sha, "code_digest": "8" * 64},
                    "branch": ci_wait["branch"], "sha": sha,
                    "complete": True, "truncated": False, "scan_stopped": False,
                    "cursor": None,
                    "checks": [{"check": "build", "state": "success", "sha": sha}]}

        result = ready([proposal_entry, ci_entry], proposal_lookup,
                       proposal_merged_budget=1, ci_status_lookup=ci_lookup, ci_budget=1)
        self.assertEqual(calls, [("proposal", WAIT_ID), ("ci", ci_wait["publication_id"])])
        self.assertEqual([item["id"] for item in result["items"]], [ci_id])
        self.assertTrue(result["coverage_complete"])

    def test_unheld_blocked_wait_is_unsupported_without_observation(self):
        calls = []
        result = ready([entry_for(holder=None, wait=proposal_wait())],
                       lambda request: calls.append(request))
        self.assertEqual(calls, [])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_required_budget_and_lookup_are_explicit(self):
        wait = proposal_wait()
        entry = entry_for(wait=wait)
        with self.assertRaises(ConversionError):
            ready([entry], lambda _: evidence_for(wait, {
                "id": WAIT_ID, "rev": 2, "holder": WORKER}), proposal_merged_budget=0)
        with self.assertRaises(ConversionError):
            ready([entry], proposal_merged_budget=1)

    def test_budget_is_independent_and_invisible_candidates_do_not_spend_it(self):
        first_wait = proposal_wait()
        second_wait = proposal_wait(proposal_id="pr-18")
        first = entry_for(WAIT_ID, wait=first_wait, created_at="2026-12-07T09:00:00+00:00")
        second = entry_for(SECOND_ID, wait=second_wait, created_at="2026-12-07T10:00:00+00:00")
        invisible_id = "wi_" + "4" * 32
        invisible = entry_for(invisible_id, holder=OTHER,
                              wait=proposal_wait(proposal_id="pr-19"))
        known = entry_for(OPEN_ID, status="open", holder=None)
        calls = []

        def lookup(request):
            calls.append(request["work_item"])
            row = {"id": request["work_item"], "rev": 2, "holder": WORKER}
            wait = first_wait if request["work_item"] == WAIT_ID else second_wait
            return evidence_for(wait, row, "open")

        result = ready([second, invisible, known, first], lookup, proposal_merged_budget=1)
        self.assertEqual(calls, [WAIT_ID])
        self.assertEqual([item["id"] for item in result["items"]], [OPEN_ID])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_doing_waiter_is_due_without_delivering_or_acknowledging(self):
        wait = proposal_wait()
        entry = entry_for(status="doing", wait=wait)
        row = {"id": WAIT_ID, "rev": 2, "holder": WORKER}
        result = ready([entry], lambda _: evidence_for(wait, row, "merged"),
                       proposal_merged_budget=1)
        self.assertEqual(result["items"][0]["status"], "doing")
        self.assertEqual(result["items"][0]["wait"], wait)


if __name__ == "__main__":
    unittest.main()
