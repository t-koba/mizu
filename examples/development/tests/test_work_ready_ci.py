"""Preparation-only exact CI wait slice in work_ready never touches the queue or VCS."""
import hashlib
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import ConversionError
    from mizu.fs import canonical
    from work_ready import project_ready

WORKER = "role:worker"
OTHER = "role:other"
WAITER = "wi_" + "f" * 32
SECOND = "wi_" + "0" * 32
THIRD = "wi_" + "1" * 32
OPEN_ID = "wi_" + "a" * 32
PUB = "d" * 64
PUB2 = "e" * 64
SHA = "a" * 40
SHA2 = "b" * 40
OTHER_SHA = "c" * 40
BRANCH = "main"
SMOKE = "b" * 32
CODE_DIGEST = "c" * 64
SNAPSHOT = "9" * 64
REPLACEMENT_SNAPSHOT = "8" * 64


def ci_wait(checks=("build",), publication_id=PUB, branch=BRANCH, sha=SHA, **extra):
    wait = {"kind": "ci", "publication_id": publication_id, "branch": branch,
            "sha": sha, "checks": list(checks)}
    wait.update(extra)
    return wait


def status_for(wait, states, **flags):
    rows = [{"check": name, "state": state, "sha": wait["sha"]}
            for name, state in zip(wait["checks"], states)]
    evidence = {"publication": {"publication_id": wait["publication_id"],
                                 "branch": wait["branch"], "published_sha": wait["sha"],
                                 "code_digest": CODE_DIGEST},
                "branch": wait["branch"], "sha": wait["sha"],
                "complete": True, "truncated": False, "scan_stopped": False,
                "cursor": None, "checks": rows}
    evidence.update(flags)
    return evidence


def entry_for(item, *, status="blocked", holder=WORKER, wait=None, seed="a", ident="b", title="Example"):
    view = {"item": item, "status": status, "rev": 2, "title": title, "holder": holder}
    if wait is not None:
        view["wait"] = wait
    seed_event = hashlib.sha256((seed + item).encode()).hexdigest()[:32]
    ident_value = hashlib.sha256((ident + item).encode()).hexdigest()[:32]
    return {"view": view, "item": item, "seed_event": seed_event, "id": ident_value}


def catalog_for(entries):
    return {"item_filter": None, "coverage_incomplete": False, "incomplete": [],
            "active": entries, "stale": []}


def ready(entries, lookup=None, **kwargs):
    params = {"role": WORKER, "capacity_limit": 10}
    if lookup is not None:
        params["ci_status_lookup"] = lookup
    params.update(kwargs)
    return project_ready(catalog_for(entries), **params)


def lookup_for(mapping, calls=None):
    def lookup(publication_id):
        if calls is not None:
            calls.append(publication_id)
        value = mapping.get(publication_id)
        if isinstance(value, Exception):
            raise value
        return value
    return lookup


def publication_ci_wait(checks=("build",), snapshot_id=SNAPSHOT,
                        code_digest=CODE_DIGEST, branch=BRANCH, **extra):
    wait = {"kind": "publication_ci", "snapshot_id": snapshot_id,
            "code_digest": code_digest, "branch": branch, "checks": list(checks)}
    wait.update(extra)
    return wait


def publication_ci_envelope(wait, state, *, receipt_matches=0, publication=None,
                            status=None, publication_outcome=None, **flags):
    evidence = {"snapshot": {"id": wait["snapshot_id"],
                              "code_digest": wait["code_digest"]},
               "publication_state": state, "receipt_matches": receipt_matches,
               "publication": publication, "status": status,
               "publication_outcome": publication_outcome, "complete": True,
               "truncated": False, "scan_stopped": False, "cursor": None}
    evidence.update(flags)
    return evidence


def publication_ci_status_for(wait, states, **flags):
    receipt = {"publication_id": PUB, "branch": wait["branch"],
               "published_sha": SHA, "code_digest": wait["code_digest"]}
    status = {"branch": wait["branch"], "sha": SHA, "complete": True,
              "truncated": False, "scan_stopped": False, "cursor": None,
              "checks": [{"check": name, "state": state, "sha": SHA}
                         for name, state in zip(wait["checks"], states)]}
    return publication_ci_envelope(wait, "published", receipt_matches=1,
                                   publication=receipt, status=status, **flags)


def publication_outcome_for(wait, item=WAITER, rev=2, holder=WORKER,
                            outcome=None, **flags):
    if outcome is None:
        outcome = {"outcome": "refused", "reason": "publisher refused this snapshot"}
    record = {"kind": "publication_outcome", "trust": "host-record",
              "work_item": item, "rev": rev, "holder": holder,
              "snapshot_id": wait["snapshot_id"], "code_digest": wait["code_digest"],
              "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
              "source_record": "host/publication_wait/" + wait["snapshot_id"],
              "source_digest": "7" * 64, "outcome": outcome,
              "observed_at": "2026-12-07T10:00:00+00:00"}
    record.update(flags)
    return record


def publication_lookup_for(mapping, calls=None):
    def lookup(request):
        if calls is not None:
            calls.append(request)
        value = mapping.get(request.get("snapshot_id"))
        if isinstance(value, Exception):
            raise value
        return value
    return lookup


class DueTests(unittest.TestCase):
    def test_all_success_is_due_preserving_status_and_wait(self):
        wait = ci_wait(checks=["build", "lint"])
        lookup = lookup_for({PUB: status_for(wait, ["success", "success"])})
        result = ready([entry_for(WAITER, wait=wait)], lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 1)
        self.assertEqual(len(result["items"]), 1)
        item = result["items"][0]
        self.assertEqual(item["id"], WAITER)
        self.assertEqual(item["status"], "blocked")
        self.assertEqual(item["wait"], wait)
        self.assertFalse(result["source_coverage_proved"])
        self.assertFalse(result["runtime_parity"])

    def test_failure_is_also_due(self):
        wait = ci_wait(checks=["build"])
        lookup = lookup_for({PUB: status_for(wait, ["failure"])})
        result = ready([entry_for(WAITER, wait=wait)], lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_mixed_success_failure_is_due(self):
        wait = ci_wait(checks=["build", "lint"])
        lookup = lookup_for({PUB: status_for(wait, ["success", "failure"])})
        result = ready([entry_for(WAITER, wait=wait)], lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_due_for_held_doing_preserves_status(self):
        wait = ci_wait(checks=["build"])
        lookup = lookup_for({PUB: status_for(wait, ["success"])})
        result = ready([entry_for(WAITER, status="doing", holder=WORKER, wait=wait)],
                       lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"][0]["status"], "doing")
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_due_with_valid_smoke_refs_is_included(self):
        wait = ci_wait(checks=["build"], smoke_refs=[SMOKE])
        lookup = lookup_for({PUB: status_for(wait, ["success"])})
        result = ready([entry_for(WAITER, wait=wait)], lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_malformed_smoke_refs_are_rejected_before_lookup_or_budget_use(self):
        malformed = ci_wait(checks=["build"], smoke_refs=["bad"])
        valid = ci_wait(checks=["build"], publication_id=PUB2, sha=SHA2)
        calls = []
        lookup = lookup_for({PUB: status_for(malformed, ["success"]),
                             PUB2: status_for(valid, ["success"])}, calls)
        result = ready(
            [entry_for(SECOND, wait=malformed), entry_for(WAITER, wait=valid)],
            lookup, ci_budget=1,
        )
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual([item["id"] for item in result["items"]], [WAITER])
        self.assertEqual(calls, [PUB2])

    def test_due_needs_no_queue_query_or_other_budgets(self):
        wait = ci_wait(checks=["build"])
        lookup = lookup_for({PUB: status_for(wait, ["success"])})
        def failing_query(request, **kwargs):
            raise AssertionError("ci slice must not query")
        result = project_ready(
            catalog_for([entry_for(WAITER, wait=wait)]),
            role=WORKER, capacity_limit=10, queue_query=failing_query,
            replay_budget=0, outside_fact_budget=0,
            ci_status_lookup=lookup, ci_budget=1,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_extra_unrelated_checks_are_ignored(self):
        wait = ci_wait(checks=["build"])
        evidence = status_for(wait, ["success"])
        evidence["checks"].append({"check": "other", "state": "pending", "sha": OTHER_SHA})
        lookup = lookup_for({PUB: evidence})
        result = ready([entry_for(WAITER, wait=wait)], lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)


class PendingTests(unittest.TestCase):
    def test_nonterminal_is_pending_without_coverage_loss(self):
        wait = ci_wait(checks=["build", "lint"])
        lookup = lookup_for({PUB: status_for(wait, ["success", "pending"])})
        result = ready([entry_for(WAITER, wait=wait)], lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 0)
        self.assertEqual(result["items"], [])

    def test_all_nonterminal_is_pending(self):
        wait = ci_wait(checks=["build"])
        lookup = lookup_for({PUB: status_for(wait, ["in_progress"])})
        result = ready([entry_for(WAITER, wait=wait)], lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"], [])

    def test_pending_preserves_no_wait_results(self):
        wait = ci_wait(checks=["build"])
        lookup = lookup_for({PUB: status_for(wait, ["queued"])})
        open_entry = entry_for(OPEN_ID, status="open", holder=WORKER, wait=None, seed="o", ident="o")
        result = ready([entry_for(WAITER, wait=wait, seed="w", ident="w"), open_entry],
                       lookup, ci_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["id"], OPEN_ID)


class UnknownTests(unittest.TestCase):
    def test_absent_check_is_unsupported(self):
        wait = ci_wait(checks=["build", "lint"])
        partial = {"publication_id": PUB, "branch": BRANCH, "sha": SHA,
                   "checks": [{"check": "build", "state": "success", "sha": SHA}]}
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({PUB: partial}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_duplicate_rows_are_unsupported(self):
        wait = ci_wait(checks=["build"])
        evidence = {"publication_id": PUB, "branch": BRANCH, "sha": SHA,
                    "checks": [{"check": "build", "state": "success", "sha": SHA},
                               {"check": "build", "state": "success", "sha": SHA}]}
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({PUB: evidence}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_wrong_sha_row_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        evidence = {"publication_id": PUB, "branch": BRANCH, "sha": SHA,
                    "checks": [{"check": "build", "state": "success", "sha": OTHER_SHA}]}
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({PUB: evidence}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_mismatched_receipt_branch_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        evidence = status_for(wait, ["success"])
        evidence["publication"]["branch"] = "other-branch"
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({PUB: evidence}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_mismatched_receipt_sha_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        evidence = status_for(wait, ["success"])
        evidence["publication"]["published_sha"] = OTHER_SHA
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({PUB: evidence}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_receipt_requires_code_digest_and_record(self):
        wait = ci_wait(checks=["build"])
        for mutate in ("missing", "bad_digest"):
            with self.subTest(mutate=mutate):
                evidence = status_for(wait, ["success"])
                if mutate == "missing":
                    evidence.pop("publication")
                else:
                    evidence["publication"]["code_digest"] = "bad"
                result = ready([entry_for(WAITER, wait=wait)],
                               lookup_for({PUB: evidence}), ci_budget=1)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_status_target_must_be_explicit_and_exact(self):
        wait = ci_wait(checks=["build"])
        for field, value in (("branch", None), ("sha", None),
                             ("branch", "other"), ("sha", OTHER_SHA)):
            with self.subTest(field=field, value=value):
                evidence = status_for(wait, ["success"])
                if value is None:
                    evidence.pop(field)
                else:
                    evidence[field] = value
                result = ready([entry_for(WAITER, wait=wait)],
                               lookup_for({PUB: evidence}), ci_budget=1)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_mismatched_publication_id_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        evidence = status_for(wait, ["success"])
        evidence["publication"]["publication_id"] = PUB2
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({PUB: evidence}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_incomplete_status_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        for flags in ({"complete": False}, {"truncated": True}, {"scan_stopped": True},
                      {"cursor": "next"}, {"complete": None}):
            with self.subTest(flags=flags):
                result = ready([entry_for(WAITER, wait=wait)],
                               lookup_for({PUB: status_for(wait, ["success"], **flags)}),
                               ci_budget=1)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_missing_completeness_metadata_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        evidence = status_for(wait, ["success"])
        for key in ("complete", "truncated", "scan_stopped", "cursor"):
            with self.subTest(key=key):
                partial = dict(evidence)
                del partial[key]
                result = ready([entry_for(WAITER, wait=wait)],
                               lookup_for({PUB: partial}), ci_budget=1)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_unknown_status_row_fields_are_unsupported(self):
        wait = ci_wait(checks=["build"])
        evidence = status_for(wait, ["success"])
        evidence["checks"][0]["unrecognized"] = True
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({PUB: evidence}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_malformed_row_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        evidence = status_for(wait, ["success"])
        evidence["checks"] = [{"check": "build", "sha": SHA}]
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({PUB: evidence}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_unavailable_lookup_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        result = ready([entry_for(WAITER, wait=wait)],
                       lookup_for({PUB: RuntimeError("boom")}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_missing_evidence_is_unsupported(self):
        wait = ci_wait(checks=["build"])
        result = ready([entry_for(WAITER, wait=wait)], lookup_for({}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_malformed_wait_is_unsupported(self):
        base = ci_wait(checks=["build"])
        bad_waits = [
            {"kind": "ci", "publication_id": PUB, "branch": BRANCH, "sha": SHA, "checks": []},
            {"kind": "ci", "publication_id": PUB, "branch": BRANCH, "sha": SHA,
             "checks": ["build", "build"]},
            {"kind": "ci", "publication_id": PUB, "branch": BRANCH, "sha": SHA,
             "checks": ["lint", "build"]},
            {"kind": "ci", "publication_id": "bad", "branch": BRANCH, "sha": SHA,
             "checks": ["build"]},
            {"kind": "ci", "publication_id": PUB, "branch": "", "sha": SHA, "checks": ["build"]},
            {"kind": "ci", "publication_id": PUB, "branch": BRANCH, "sha": "bad",
             "checks": ["build"]},
            {"kind": "ci", "publication_id": PUB, "branch": BRANCH, "sha": SHA,
             "checks": ["build"], "extra": 1},
        ]
        for bad in bad_waits:
            with self.subTest(bad=bad):
                calls = []
                result = ready([entry_for(WAITER, wait=bad)],
                               lookup_for({PUB: status_for(base, ["success"])}, calls),
                               ci_budget=1)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["items"], [])
                self.assertEqual(calls, [])

    def test_unknown_preserves_no_wait_results(self):
        wait = ci_wait(checks=["build"])
        open_entry = entry_for(OPEN_ID, status="open", holder=WORKER, wait=None, seed="o", ident="o")
        result = ready([entry_for(WAITER, wait=wait, seed="w", ident="w"), open_entry],
                       lookup_for({}), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["id"], OPEN_ID)

    def test_invisible_ci_needs_no_budget_or_lookup(self):
        wait = ci_wait(checks=["build"])
        def failing_lookup(publication_id):
            raise AssertionError("invisible candidate must not look up")
        result = ready([entry_for(WAITER, holder=OTHER, wait=wait)],
                       failing_lookup)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 0)
        self.assertEqual(result["unsupported_count"], 0)

    def test_other_wait_kinds_stay_unsupported(self):
        wait = {"kind": "bogus", "publication_id": PUB, "branch": BRANCH, "sha": SHA,
                "checks": ["build"]}
        result = ready([entry_for(WAITER, wait=wait)],
                       lookup_for({PUB: status_for(ci_wait(), ["success"])}), ci_budget=1)
        self.assertEqual(result["items"], [])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)


class BudgetTests(unittest.TestCase):
    def test_missing_budget_or_lookup_raises(self):
        wait = ci_wait(checks=["build"])
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)],
                  lookup_for({PUB: status_for(wait, ["success"])}))
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)],
                  lookup_for({PUB: status_for(wait, ["success"])}), ci_budget=0)
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)], ci_budget=1)
        with self.assertRaises(ConversionError):
            project_ready(catalog_for([entry_for(WAITER, wait=wait)]),
                          role=WORKER, capacity_limit=10,
                          ci_status_lookup="not-callable", ci_budget=1)

    def test_malformed_only_needs_no_budget(self):
        bad = {"kind": "ci", "publication_id": "bad", "branch": BRANCH, "sha": SHA,
               "checks": ["build"]}
        result = ready([entry_for(WAITER, wait=bad)])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_exhaustion_leaves_lower_priority_unsupported(self):
        first = "wi_" + "00" * 16
        second = "wi_" + "ff" * 16
        wait_first = ci_wait(checks=["build"])
        wait_second = ci_wait(checks=["build"], publication_id=PUB2)
        open_entry = entry_for(OPEN_ID, status="open", holder=WORKER, wait=None,
                               seed="open", ident="open")
        entries = [
            entry_for(second, wait=wait_second, seed="s2", ident="i2"),
            entry_for(first, wait=wait_first, seed="s1", ident="i1"),
            open_entry,
        ]
        calls = []
        mapping = {PUB: status_for(wait_first, ["success"]),
                   PUB2: status_for(wait_second, ["success"])}
        result = ready(entries, lookup_for(mapping, calls), ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        ids = sorted(item["id"] for item in result["items"])
        self.assertIn(first, ids)
        self.assertIn(OPEN_ID, ids)
        self.assertNotIn(second, ids)
        self.assertEqual(len(calls), 1)

    def test_ci_and_other_budgets_are_independent(self):
        object_wait = {"kind": "object_resolved",
                       "subject": {"type": "work_item", "id": "wi_" + "1" * 32}}
        wait = ci_wait(checks=["build"])
        entries = [entry_for(WAITER, wait=wait, seed="c", ident="c"),
                   entry_for(SECOND, wait=object_wait, seed="o", ident="o")]
        with self.assertRaises(ConversionError):
            ready(entries, lookup_for({PUB: status_for(wait, ["success"])}), ci_budget=1)
        with self.assertRaises(ConversionError):
            project_ready(catalog_for(entries), role=WORKER, capacity_limit=10,
                          ci_status_lookup=lookup_for({PUB: status_for(wait, ["success"])}),
                          replay_budget=1, schema={"x": 1},
                          queue_query=lambda request, **kwargs: (_ for _ in ()).throw(
                              AssertionError("unreachable")))

    def test_ci_does_not_spend_other_budgets(self):
        wait = ci_wait(checks=["build"])
        calls = []
        result = ready([entry_for(WAITER, wait=wait)],
                       lookup_for({PUB: status_for(wait, ["success"])}, calls),
                       ci_budget=1, replay_budget=0, outside_fact_budget=0)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(len(calls), 1)

    def test_ci_never_calls_queue_or_wall_clock(self):
        import work_ready as wr
        import inspect
        source = inspect.getsource(wr.project_ready) + inspect.getsource(wr)
        self.assertNotIn("time.time", source)
        self.assertNotIn("datetime.now", source)
        self.assertNotIn("os.environ", source)
        for forbidden in ("urllib", "socket", "subprocess", "invoke("):
            self.assertNotIn(forbidden, source)


class PublicationCiTests(unittest.TestCase):
    def project(self, wait, evidence, **kwargs):
        kwargs.setdefault("ci_wait_descendants", False)
        lookup = publication_lookup_for({wait["snapshot_id"]: evidence})
        return ready([entry_for(WAITER, wait=wait)],
                     publication_ci_status_lookup=lookup,
                     publication_ci_branch=BRANCH, publication_ci_budget=1, **kwargs)

    def test_published_terminal_status_is_due_and_preserves_wait(self):
        wait = publication_ci_wait(checks=["build", "lint"], smoke_refs=[SMOKE])
        evidence = publication_ci_status_for(wait, ["success", "failure"])
        result = self.project(wait, evidence, replay_budget=0, outside_fact_budget=0, ci_budget=0)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["items"][0]["status"], "blocked")
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_due_for_held_doing_preserves_status_and_holder(self):
        wait = publication_ci_wait()
        evidence = publication_ci_status_for(wait, ["success"])
        result = ready([entry_for(WAITER, status="doing", holder=WORKER, wait=wait)],
                       publication_ci_status_lookup=publication_lookup_for(
                           {SNAPSHOT: evidence}),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"][0]["status"], "doing")
        self.assertEqual(result["items"][0]["holder"], WORKER)

    def test_published_nonterminal_status_is_pending(self):
        wait = publication_ci_wait(checks=["build"])
        evidence = publication_ci_status_for(wait, ["in_progress"])
        result = self.project(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["items"], [])

    def test_explicit_prepublication_states_are_pending(self):
        wait = publication_ci_wait()
        for state in ("awaiting_review", "approved_queued"):
            with self.subTest(state=state):
                result = self.project(wait, publication_ci_envelope(wait, state))
                self.assertTrue(result["coverage_complete"])
                self.assertEqual(result["items"], [])

    def test_missing_receipt_without_explicit_state_is_unsupported(self):
        wait = publication_ci_wait()
        evidence = publication_ci_envelope(wait, None)
        result = self.project(wait, evidence)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_unrecognized_publication_state_is_unsupported(self):
        wait = publication_ci_wait()
        result = self.project(wait, publication_ci_envelope(wait, "changes_requested"))
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_malformed_publication_state_is_unsupported_not_an_exception(self):
        wait = publication_ci_wait()
        result = self.project(wait, publication_ci_envelope(wait, []))
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_lookup_request_is_exactly_bound_to_candidate(self):
        wait = publication_ci_wait(smoke_refs=[SMOKE])
        evidence = publication_ci_status_for(wait, ["success"])
        calls = []
        result = ready([entry_for(WAITER, wait=wait)],
                       publication_ci_status_lookup=publication_lookup_for(
                           {SNAPSHOT: evidence}, calls),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertEqual(result["total"], 1)
        self.assertEqual(len(calls), 1)
        self.assertEqual(set(calls[0]), {"snapshot_id", "code_digest", "branch",
                                         "work_item", "rev", "holder", "wait_digest",
                                         "ci_wait_descendants"})
        self.assertIs(calls[0]["ci_wait_descendants"], False)
        self.assertEqual(calls[0]["snapshot_id"], SNAPSHOT)
        self.assertEqual(calls[0]["code_digest"], CODE_DIGEST)
        self.assertEqual(calls[0]["branch"], BRANCH)
        self.assertEqual(calls[0]["work_item"], WAITER)
        self.assertEqual(calls[0]["rev"], 2)
        self.assertEqual(calls[0]["holder"], WORKER)
        self.assertEqual(calls[0]["wait_digest"], hashlib.sha256(canonical(wait)).hexdigest())

    def test_exact_host_refusal_is_due(self):
        wait = publication_ci_wait()
        record = publication_outcome_for(wait)
        evidence = publication_ci_envelope(wait, None, publication_outcome=record)
        result = self.project(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_exact_host_supersession_is_due(self):
        wait = publication_ci_wait()
        outcome = {"outcome": "superseded",
                   "replacement": {"snapshot_id": REPLACEMENT_SNAPSHOT,
                                  "code_digest": "6" * 64}}
        record = publication_outcome_for(wait, outcome=outcome)
        evidence = publication_ci_envelope(wait, None, publication_outcome=record)
        result = self.project(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_host_outcome_must_match_current_item_revision_holder_and_digests(self):
        wait = publication_ci_wait()
        mutations = (("work_item", SECOND), ("rev", 1), ("holder", OTHER),
                     ("wait_digest", "5" * 64), ("snapshot_id", "5" * 64),
                     ("code_digest", "5" * 64), ("source_digest", "bad"))
        for field, value in mutations:
            with self.subTest(field=field):
                record = publication_outcome_for(wait)
                record[field] = value
                evidence = publication_ci_envelope(wait, None,
                                                   publication_outcome=record)
                result = self.project(wait, evidence)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_receipt_snapshot_and_code_digest_must_match(self):
        wait = publication_ci_wait()
        for field, value in (("code_digest", "5" * 64), ("snapshot_id", "5" * 64)):
            with self.subTest(field=field):
                evidence = publication_ci_status_for(wait, ["success"])
                evidence["publication"][field] = value
                result = self.project(wait, evidence)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["items"], [])

    def test_publication_requires_one_exact_receipt(self):
        wait = publication_ci_wait()
        for count in (0, 2):
            with self.subTest(count=count):
                evidence = publication_ci_status_for(wait, ["success"])
                evidence["receipt_matches"] = count
                result = self.project(wait, evidence)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["items"], [])

    def test_duplicate_or_wrong_sha_checks_are_unsupported(self):
        wait = publication_ci_wait(checks=["build", "lint"])
        evidence = publication_ci_status_for(wait, ["success", "failure"])
        evidence["status"]["checks"][1]["check"] = "build"
        result = self.project(wait, evidence)
        self.assertFalse(result["coverage_complete"])
        evidence = publication_ci_status_for(wait, ["success", "failure"])
        evidence["status"]["checks"][1]["sha"] = OTHER_SHA
        result = self.project(wait, evidence)
        self.assertFalse(result["coverage_complete"])

    def test_status_must_be_complete_and_exact(self):
        wait = publication_ci_wait()
        evidence = publication_ci_status_for(wait, ["success"])
        evidence["status"]["complete"] = False
        result = self.project(wait, evidence)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["total"], 0)

    def test_wrong_status_sha_is_unsupported(self):
        wait = publication_ci_wait()
        evidence = publication_ci_status_for(wait, ["success"])
        evidence["status"]["sha"] = OTHER_SHA
        result = self.project(wait, evidence)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["items"], [])

    def test_extra_wait_fields_fail_before_lookup_or_budget(self):
        malformed = publication_ci_wait(unrelated="extra")
        calls = []
        result = ready([entry_for(WAITER, wait=malformed)],
                       publication_ci_status_lookup=publication_lookup_for({}, calls),
                       publication_ci_branch=BRANCH, publication_ci_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(calls, [])

    def test_malformed_wait_fails_before_lookup_or_budget(self):
        malformed = publication_ci_wait(smoke_refs=["bad"])
        valid = publication_ci_wait(snapshot_id="4" * 64)
        calls = []
        mapping = {SNAPSHOT: publication_ci_envelope(malformed, "awaiting_review"),
                   valid["snapshot_id"]: publication_ci_status_for(valid, ["success"])}
        result = ready([entry_for(SECOND, wait=malformed), entry_for(WAITER, wait=valid)],
                       publication_ci_status_lookup=publication_lookup_for(mapping, calls),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"][0]["wait"], valid)
        self.assertEqual([call["snapshot_id"] for call in calls], [valid["snapshot_id"]])

    def test_branch_policy_mismatch_is_rejected_before_lookup(self):
        wait = publication_ci_wait()
        calls = []
        lookup = publication_lookup_for({SNAPSHOT: publication_ci_status_for(wait, ["success"])}, calls)
        result = ready([entry_for(WAITER, wait=wait)], publication_ci_status_lookup=lookup,
                       publication_ci_branch="other", publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(calls, [])

    def test_required_budget_lookup_and_branch_policy(self):
        wait = publication_ci_wait()
        evidence = publication_ci_status_for(wait, ["success"])
        lookup = publication_lookup_for({SNAPSHOT: evidence})
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)], publication_ci_status_lookup=lookup,
                  publication_ci_branch=BRANCH, ci_wait_descendants=False)
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)], publication_ci_branch=BRANCH,
                  publication_ci_budget=1, ci_wait_descendants=False)
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)], publication_ci_status_lookup=lookup,
                  publication_ci_budget=1, ci_wait_descendants=False)
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)], publication_ci_status_lookup=lookup,
                  publication_ci_branch=BRANCH, publication_ci_budget=1)
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)], publication_ci_status_lookup=lookup,
                  publication_ci_branch=BRANCH, publication_ci_budget=1,
                  ci_wait_descendants=None)
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)], publication_ci_status_lookup=lookup,
                  publication_ci_branch=BRANCH, publication_ci_budget=1,
                  ci_wait_descendants=1)
        with self.assertRaises(ConversionError):
            project_ready(catalog_for([entry_for(WAITER, wait=wait)]),
                          role=WORKER, capacity_limit=10,
                          publication_ci_status_lookup=lookup,
                          publication_ci_branch=BRANCH, publication_ci_budget=1,
                          ci_wait_descendants="true")

    def test_invisible_candidate_needs_no_publication_ci_configuration(self):
        wait = publication_ci_wait()
        result = ready([entry_for(WAITER, holder=OTHER, wait=wait)])
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"], [])

    def test_publication_ci_budget_preserves_ordered_known_rows(self):
        first = "wi_" + "00" * 16
        second = "wi_" + "ff" * 16
        wait_first = publication_ci_wait(snapshot_id="4" * 64)
        wait_second = publication_ci_wait(snapshot_id="5" * 64)
        calls = []
        mapping = {wait_first["snapshot_id"]: publication_ci_status_for(wait_first, ["success"]),
                   wait_second["snapshot_id"]: publication_ci_status_for(wait_second, ["success"])}
        result = ready([entry_for(second, wait=wait_second),
                        entry_for(first, wait=wait_first)],
                       publication_ci_status_lookup=publication_lookup_for(mapping, calls),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual([item["id"] for item in result["items"]], [first])
        self.assertEqual([call["snapshot_id"] for call in calls], [wait_first["snapshot_id"]])

    def test_publication_ci_budget_is_independent_of_other_wait_budgets(self):
        wait = publication_ci_wait()
        ci = ci_wait(checks=["build"])
        entries = [entry_for(SECOND, wait=ci), entry_for(WAITER, wait=wait)]
        result = ready(entries, lookup_for({PUB: status_for(ci, ["success"])}),
                       ci_budget=1, publication_ci_status_lookup=
                       publication_lookup_for({SNAPSHOT: publication_ci_status_for(wait, ["success"])}),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False,
                       replay_budget=0, outside_fact_budget=0)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual({item["id"] for item in result["items"]}, {SECOND, WAITER})


class StrictDescendantTests(unittest.TestCase):
    DESC_SNAPSHOT = "7" * 64
    DESC_DIGEST = "6" * 64
    DESC_SHA = "d" * 40
    DESC_PUB = "f" * 64
    PROOF = "a" * 64

    _MISSING = object()
    def candidate(self, wait, snapshot_id=None, code_digest=None, distance=1,
                  proof=_MISSING, publication_id=None, sha=None, states=None,
                  branch=BRANCH, **extra):
        if snapshot_id is None:
            snapshot_id = self.DESC_SNAPSHOT
        if code_digest is None:
            code_digest = self.DESC_DIGEST
        if proof is self._MISSING:
            proof = self.PROOF
        if publication_id is None:
            publication_id = self.DESC_PUB
        if sha is None:
            sha = self.DESC_SHA
        states = list(states) if states is not None else ["success"] * len(wait["checks"])
        receipt = {"publication_id": publication_id, "branch": branch,
                   "published_sha": sha, "code_digest": code_digest,
                   "snapshot_id": snapshot_id}
        status = {"branch": branch, "sha": sha, "complete": True,
                  "truncated": False, "scan_stopped": False, "cursor": None,
                  "checks": [{"check": name, "state": state, "sha": sha}
                             for name, state in zip(wait["checks"], states)]}
        cand = {"snapshot": {"id": snapshot_id, "code_digest": code_digest},
                "ancestry_distance": distance, "ancestry_proof": proof,
                "receipt_matches": 1, "publication": receipt, "status": status}
        cand.update(extra)
        return cand

    def section(self, wait, candidates, item=WAITER, rev=2, holder=WORKER, **extra):
        section = {"work_item": item, "rev": rev, "holder": holder,
                   "snapshot_id": wait["snapshot_id"],
                   "code_digest": wait["code_digest"], "branch": wait["branch"],
                   "wait_digest": hashlib.sha256(canonical(wait)).hexdigest(),
                   "ci_wait_descendants": True, "complete": True,
                   "truncated": False, "scan_stopped": False, "cursor": None,
                   "candidates": list(candidates)}
        section.update(extra)
        return section

    def envelope(self, wait, state, candidates, section_extra=None, **exact_extra):
        # Build an exact envelope then attach a bounded descendants section.
        if state in ("awaiting_review", "approved_queued"):
            base = publication_ci_envelope(wait, state, **exact_extra)
        elif state == "published-terminal":
            base = publication_ci_status_for(wait, ["success"])
            base.update(exact_extra)
        else:
            base = publication_ci_envelope(wait, state, **exact_extra)
        section_extra = section_extra or {}
        base["descendants"] = self.section(wait, candidates, **section_extra)
        return base

    def project_desc(self, wait, evidence, **kwargs):
        kwargs.setdefault("ci_wait_descendants", True)
        kwargs.setdefault("publication_ci_descendant_budget", 2)
        lookup = publication_lookup_for({wait["snapshot_id"]: evidence})
        return ready([entry_for(WAITER, wait=wait)],
                     publication_ci_status_lookup=lookup,
                     publication_ci_branch=BRANCH, publication_ci_budget=1,
                     **kwargs)

    def test_request_carries_descendants_policy_true(self):
        wait = publication_ci_wait()
        evidence = self.envelope(wait, "approved_queued", [])
        calls = []
        result = ready([entry_for(WAITER, wait=wait)],
                       publication_ci_status_lookup=publication_lookup_for(
                           {SNAPSHOT: evidence}, calls),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=True,
                       publication_ci_descendant_budget=2)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(len(calls), 1)
        self.assertIs(calls[0]["ci_wait_descendants"], True)
        self.assertEqual(calls[0]["publication_ci_descendant_budget"], 2)
        self.assertEqual(calls[0]["wait_digest"],
                         hashlib.sha256(canonical(wait)).hexdigest())

    def test_strict_descendant_success_is_due(self):
        wait = publication_ci_wait()
        cand = self.candidate(wait, states=["success"])
        evidence = self.envelope(wait, "approved_queued", [cand])
        result = self.project_desc(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["wait"], wait)
        self.assertEqual(result["items"][0]["status"], "blocked")

    def test_strict_descendant_failure_is_due(self):
        wait = publication_ci_wait(checks=["build"])
        cand = self.candidate(wait, states=["failure"])
        evidence = self.envelope(wait, "awaiting_review", [cand])
        result = self.project_desc(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_strict_descendant_mixed_terminal_is_due(self):
        wait = publication_ci_wait(checks=["build", "lint"])
        cand = self.candidate(wait, states=["success", "failure"])
        evidence = self.envelope(wait, "approved_queued", [cand])
        result = self.project_desc(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_exact_terminal_with_empty_descendants_is_due(self):
        wait = publication_ci_wait(checks=["build"])
        exact = publication_ci_status_for(wait, ["success"])
        exact["descendants"] = self.section(wait, [])
        result = self.project_desc(wait, exact)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_exact_terminal_with_nonterminal_descendants_is_due(self):
        wait = publication_ci_wait(checks=["build"])
        exact = publication_ci_status_for(wait, ["success"])
        exact["descendants"] = self.section(
            wait, [self.candidate(wait, states=["pending"])])
        result = self.project_desc(wait, exact)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_exact_pending_with_empty_descendants_stays_pending(self):
        wait = publication_ci_wait()
        evidence = self.envelope(wait, "approved_queued", [])
        result = self.project_desc(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 0)
        self.assertEqual(result["items"], [])
        self.assertEqual(result["total"], 0)

    def test_exact_pending_with_nonterminal_descendants_stays_pending(self):
        wait = publication_ci_wait(checks=["build", "lint"])
        cand = self.candidate(wait, states=["pending", "in_progress"])
        evidence = self.envelope(wait, "approved_queued", [cand])
        result = self.project_desc(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"], [])

    def test_exact_published_pending_with_empty_descendants_stays_pending(self):
        wait = publication_ci_wait(checks=["build"])
        exact = publication_ci_status_for(wait, ["pending"])
        exact["descendants"] = self.section(wait, [])
        result = self.project_desc(wait, exact)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"], [])

    def test_exact_approved_queued_missing_descendants_is_unsupported(self):
        wait = publication_ci_wait()
        evidence = publication_ci_envelope(wait, "approved_queued")
        result = self.project_desc(wait, evidence)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_exact_pending_with_incomplete_descendant_coverage_is_unsupported(self):
        wait = publication_ci_wait()
        for extra in ({"complete": False}, {"truncated": True},
                      {"scan_stopped": True}, {"cursor": "cursor"}):
            with self.subTest(extra=extra):
                evidence = self.envelope(wait, "approved_queued", [],
                                         section_extra=extra)
                result = self.project_desc(wait, evidence)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_non_strict_or_missing_proof_is_unsupported(self):
        wait = publication_ci_wait()
        cases = [
            {"distance": 0},
            {"distance": -1},
            {"distance": True},
            {"distance": "1"},
            {"proof": "bad"},
            {"proof": None},
            {"snapshot_id": SNAPSHOT},
        ]
        for mutate in cases:
            with self.subTest(mutate=mutate):
                cand_kwargs = dict(mutate)
                # Map snapshot_id mutation into candidate snapshot.
                cand = self.candidate(wait, **cand_kwargs)
                evidence = self.envelope(wait, "approved_queued", [cand])
                result = self.project_desc(wait, evidence)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_descendant_receipt_and_endpoint_mismatches_are_unsupported(self):
        wait = publication_ci_wait()
        base = self.candidate(wait, states=["success"])
        mutations = []
        bad_branch = dict(base)
        bad_branch["publication"] = dict(base["publication"], branch="other")
        bad_branch["status"] = dict(base["status"], branch="other")
        mutations.append(bad_branch)
        bad_digest = dict(base)
        bad_digest["publication"] = dict(base["publication"], code_digest="5" * 64)
        mutations.append(bad_digest)
        bad_sha = dict(base)
        bad_sha["status"] = dict(base["status"], sha=OTHER_SHA)
        mutations.append(bad_sha)
        bad_matches = dict(base, receipt_matches=0)
        mutations.append(bad_matches)
        bad_matches2 = dict(base, receipt_matches=2)
        mutations.append(bad_matches2)
        for cand in mutations:
            with self.subTest(cand=cand["publication"]):
                evidence = self.envelope(wait, "approved_queued", [cand])
                result = self.project_desc(wait, evidence)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_descendant_check_mismatches_are_unsupported(self):
        wait = publication_ci_wait(checks=["build", "lint"])
        evidence = self.envelope(
            wait, "approved_queued",
            [self.candidate(wait, states=["success", "success"])])
        # Duplicate check row.
        dup = self.candidate(wait, states=["success", "success"])
        dup["status"]["checks"][1]["check"] = "build"
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [dup]))
        self.assertFalse(result["coverage_complete"])
        # Wrong SHA row.
        wrong = self.candidate(wait, states=["success", "success"])
        wrong["status"]["checks"][1]["sha"] = OTHER_SHA
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [wrong]))
        self.assertFalse(result["coverage_complete"])
        # Incomplete status view.
        incomplete = self.candidate(wait, states=["success", "success"])
        incomplete["status"] = dict(incomplete["status"], complete=False)
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [incomplete]))
        self.assertFalse(result["coverage_complete"])
        # Missing check row (partial set treated as unknown, not pending).
        partial = self.candidate(wait, states=["success", "success"])
        partial["status"]["checks"] = partial["status"]["checks"][:1]
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [partial]))
        self.assertFalse(result["coverage_complete"])

    def test_duplicate_descendant_snapshots_are_unsupported(self):
        wait = publication_ci_wait()
        cand = self.candidate(wait, states=["pending"])
        evidence = self.envelope(wait, "approved_queued", [cand, dict(cand)])
        result = self.project_desc(wait, evidence)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_descendant_receipt_snapshot_id_is_mandatory(self):
        wait = publication_ci_wait()
        cand = self.candidate(wait, states=["success"])
        self.assertEqual(cand["publication"]["snapshot_id"], self.DESC_SNAPSHOT)
        result = self.project_desc(wait, self.envelope(wait, "approved_queued", [cand]))
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        missing = self.candidate(wait, states=["success"])
        del missing["publication"]["snapshot_id"]
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [missing]))
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        wrong = self.candidate(wait, states=["success"])
        wrong["publication"]["snapshot_id"] = "5" * 64
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [wrong]))
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_descendant_candidates_require_strictly_increasing_snapshot_id(self):
        wait = publication_ci_wait()
        low = "6" * 64
        high = self.DESC_SNAPSHOT
        low_pending = self.candidate(wait, snapshot_id=low, states=["pending"])
        high_pending = self.candidate(wait, snapshot_id=high, states=["pending"])
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [low_pending, high_pending]))
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"], [])
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [high_pending, low_pending]))
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        low_term = self.candidate(wait, snapshot_id=low, states=["success"])
        high_term = self.candidate(wait, snapshot_id=high, states=["success"])
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [low_term, high_term]))
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        result = self.project_desc(
            wait, self.envelope(wait, "approved_queued", [high_term, low_term]))
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_exact_terminal_with_absent_descendants_is_due(self):
        wait = publication_ci_wait()
        exact = publication_ci_status_for(wait, ["success"])
        self.assertNotIn("descendants", exact)
        result = self.project_desc(wait, exact)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_exact_terminal_with_invalid_descendants_is_still_due(self):
        wait = publication_ci_wait()
        exact = publication_ci_status_for(wait, ["success"])
        exact["descendants"] = self.section(wait, [], complete=False)
        result = self.project_desc(wait, exact)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        bad = self.candidate(wait, states=["success"])
        bad["status"]["checks"][0]["sha"] = OTHER_SHA
        exact_invalid = publication_ci_status_for(wait, ["success"])
        exact_invalid["descendants"] = self.section(wait, [bad])
        result = self.project_desc(wait, exact_invalid)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_exact_host_terminal_with_absent_descendants_is_due(self):
        wait = publication_ci_wait()
        record = publication_outcome_for(wait)
        exact = publication_ci_envelope(wait, None, publication_outcome=record)
        self.assertNotIn("descendants", exact)
        result = self.project_desc(wait, exact)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_descendant_terminal_with_unknown_exact_state_is_due(self):
        wait = publication_ci_wait()
        cand = self.candidate(wait, states=["success"])
        evidence = publication_ci_envelope(wait, None)
        evidence["descendants"] = self.section(wait, [cand])
        result = self.project_desc(wait, evidence)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        evidence_unrecognized = publication_ci_envelope(wait, "changes_requested")
        evidence_unrecognized["descendants"] = self.section(wait, [cand])
        result = self.project_desc(wait, evidence_unrecognized)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_unknown_exact_without_terminal_descendant_is_unsupported(self):
        wait = publication_ci_wait()
        empty = publication_ci_envelope(wait, None)
        empty["descendants"] = self.section(wait, [])
        result = self.project_desc(wait, empty)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        nonterminal = self.candidate(wait, states=["pending"])
        pending_view = publication_ci_envelope(wait, None)
        pending_view["descendants"] = self.section(wait, [nonterminal])
        result = self.project_desc(wait, pending_view)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        invalid = publication_ci_envelope(wait, None)
        invalid["descendants"] = self.section(wait, [], complete=False)
        result = self.project_desc(wait, invalid)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_descendant_binding_mismatches_are_unsupported(self):
        wait = publication_ci_wait()
        cand = self.candidate(wait, states=["success"])
        for field, value in (("work_item", SECOND), ("rev", 1),
                             ("holder", OTHER), ("snapshot_id", "5" * 64),
                             ("code_digest", "5" * 64), ("branch", "other"),
                             ("wait_digest", "5" * 64),
                             ("ci_wait_descendants", False)):
            with self.subTest(field=field):
                evidence = self.envelope(wait, "approved_queued", [cand],
                                         section_extra={field: value})
                result = self.project_desc(wait, evidence)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)

    def test_terminal_candidate_after_invalid_candidate_is_still_unsupported(self):
        wait = publication_ci_wait()
        good = self.candidate(wait, snapshot_id="6" * 64, states=["success"])
        bad = self.candidate(wait, snapshot_id=self.DESC_SNAPSHOT, states=["success"])
        bad["status"]["checks"][0]["sha"] = OTHER_SHA
        evidence = self.envelope(wait, "approved_queued", [good, bad])
        result = self.project_desc(wait, evidence)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["items"], [])

    def test_history_order_does_not_prove_ancestry(self):
        # A candidate without distance/proof is unsupported even though it
        # appears first in the ordered list.
        wait = publication_ci_wait()
        cand = self.candidate(wait, states=["success"])
        cand.pop("ancestry_distance")
        evidence = self.envelope(wait, "approved_queued", [cand])
        result = self.project_desc(wait, evidence)
        self.assertFalse(result["coverage_complete"])

    def test_false_retains_exact_only_behavior(self):
        wait = publication_ci_wait()
        # Exact pending without any descendant section stays pending.
        evidence = publication_ci_envelope(wait, "approved_queued")
        result = ready([entry_for(WAITER, wait=wait)],
                       publication_ci_status_lookup=publication_lookup_for(
                           {SNAPSHOT: evidence}),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"], [])
        # Any descendant section is rejected when false.
        with_desc = publication_ci_envelope(wait, "approved_queued")
        with_desc["descendants"] = self.section(
            wait, [self.candidate(wait, states=["success"])])
        result = ready([entry_for(WAITER, wait=wait)],
                       publication_ci_status_lookup=publication_lookup_for(
                           {SNAPSHOT: with_desc}),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        # Exact terminal stays due when false, without descendants.
        exact_due = publication_ci_status_for(wait, ["success"])
        result = ready([entry_for(WAITER, wait=wait)],
                       publication_ci_status_lookup=publication_lookup_for(
                           {SNAPSHOT: exact_due}),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)

    def test_receipt_pinned_ci_semantics_never_change(self):
        wait = ci_wait(checks=["build"])
        evidence = status_for(wait, ["success"])
        for policy in (False, True):
            with self.subTest(policy=policy):
                result = ready([entry_for(WAITER, wait=wait)],
                               lookup_for({PUB: evidence}), ci_budget=1,
                               publication_ci_branch=BRANCH,
                               publication_ci_budget=1,
                               ci_wait_descendants=policy,
                               replay_budget=0, outside_fact_budget=0)
                # No publication_ci waiter exists; the extra policy is inert.
                self.assertTrue(result["coverage_complete"])
                self.assertEqual(result["total"], 1)

    def test_descendant_budget_preserves_order_and_single_call(self):
        first = "wi_" + "00" * 16
        second = "wi_" + "ff" * 16
        wait_first = publication_ci_wait(snapshot_id="4" * 64)
        wait_second = publication_ci_wait(snapshot_id="5" * 64)
        calls = []
        mapping = {
            wait_first["snapshot_id"]: self.envelope(
                wait_first, "approved_queued", [],
                section_extra={"work_item": first}),
            wait_second["snapshot_id"]: self.envelope(
                wait_second, "approved_queued",
                [self.candidate(wait_second, states=["success"])],
                section_extra={"work_item": second}),
        }
        result = ready([entry_for(second, wait=wait_second),
                        entry_for(first, wait=wait_first)],
                       publication_ci_status_lookup=publication_lookup_for(mapping, calls),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=True,
                       publication_ci_descendant_budget=2)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual([call["snapshot_id"] for call in calls],
                         [wait_first["snapshot_id"]])
        self.assertTrue(all(call["ci_wait_descendants"] is True for call in calls))
        self.assertTrue(all(call["publication_ci_descendant_budget"] == 2
                            for call in calls))

    def test_descendant_budget_is_required_when_enabled(self):
        wait = publication_ci_wait()
        evidence = self.envelope(wait, "approved_queued", [])
        lookup = publication_lookup_for({SNAPSHOT: evidence})
        with self.assertRaises(ConversionError):
            ready([entry_for(WAITER, wait=wait)],
                  publication_ci_status_lookup=lookup,
                  publication_ci_branch=BRANCH, publication_ci_budget=1,
                  ci_wait_descendants=True)
        for bad in (0, -1, "2", 2.0, True):
            with self.subTest(bad=bad):
                with self.assertRaises(ConversionError):
                    ready([entry_for(WAITER, wait=wait)],
                          publication_ci_status_lookup=lookup,
                          publication_ci_branch=BRANCH, publication_ci_budget=1,
                          ci_wait_descendants=True,
                          publication_ci_descendant_budget=bad)

    def test_descendant_request_shape_carries_budget_bound(self):
        wait = publication_ci_wait()
        evidence = self.envelope(wait, "approved_queued", [])
        calls = []
        result = ready([entry_for(WAITER, wait=wait)],
                       publication_ci_status_lookup=publication_lookup_for(
                           {SNAPSHOT: evidence}, calls),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=True,
                       publication_ci_descendant_budget=3)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(len(calls), 1)
        self.assertEqual(set(calls[0]),
                         {"snapshot_id", "code_digest", "branch", "work_item",
                          "rev", "holder", "wait_digest", "ci_wait_descendants",
                          "publication_ci_descendant_budget"})
        self.assertEqual(calls[0]["publication_ci_descendant_budget"], 3)

    def test_over_budget_candidates_are_unsupported_never_pending(self):
        wait = publication_ci_wait()
        low = self.candidate(wait, snapshot_id="6" * 64, states=["pending"])
        high = self.candidate(wait, snapshot_id=self.DESC_SNAPSHOT,
                              states=["pending"])
        evidence = self.envelope(wait, "approved_queued", [low, high])
        result = self.project_desc(
            wait, evidence, publication_ci_descendant_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_over_budget_terminal_candidate_is_still_unsupported(self):
        wait = publication_ci_wait()
        low = self.candidate(wait, snapshot_id="6" * 64, states=["success"])
        high = self.candidate(wait, snapshot_id=self.DESC_SNAPSHOT,
                              states=["success"])
        evidence = self.envelope(wait, "approved_queued", [low, high])
        result = self.project_desc(
            wait, evidence, publication_ci_descendant_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_exact_terminal_with_over_budget_descendants_is_still_due(self):
        wait = publication_ci_wait()
        exact = publication_ci_status_for(wait, ["success"])
        low = self.candidate(wait, snapshot_id="6" * 64, states=["pending"])
        high = self.candidate(wait, snapshot_id=self.DESC_SNAPSHOT,
                              states=["pending"])
        exact["descendants"] = self.section(wait, [low, high])
        result = self.project_desc(
            wait, exact, publication_ci_descendant_budget=1)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["wait"], wait)

    def test_false_needs_no_descendant_budget_and_sends_no_bound(self):
        wait = publication_ci_wait()
        evidence = publication_ci_status_for(wait, ["success"])
        calls = []
        result = ready([entry_for(WAITER, wait=wait)],
                       publication_ci_status_lookup=publication_lookup_for(
                           {SNAPSHOT: evidence}, calls),
                       publication_ci_branch=BRANCH, publication_ci_budget=1,
                       ci_wait_descendants=False)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(set(calls[0]),
                         {"snapshot_id", "code_digest", "branch", "work_item",
                          "rev", "holder", "wait_digest",
                          "ci_wait_descendants"})


if __name__ == "__main__":
    unittest.main()
