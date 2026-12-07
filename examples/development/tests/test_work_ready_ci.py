"""Preparation-only exact CI wait slice in work_ready never touches the queue or VCS."""
import hashlib
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import ConversionError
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


if __name__ == "__main__":
    unittest.main()
