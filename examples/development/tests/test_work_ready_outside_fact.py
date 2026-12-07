"""Preparation-only exact outside-fact slice in work_ready never scans or delivers."""
import hashlib
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from convert_work import ConversionError
    from mizu.kernel import QueueStore, parse_queues
    from mizu.kernel.queue_query import query_queue
    from work_ready import project_ready

QUEUES = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]
DECLARATIONS = parse_queues(QUEUES)
WORKER = "role:worker"
OPERATOR = "operator"
WAITER = "wi_" + "f" * 32
OTHER = "wi_" + "0" * 32
THIRD = "wi_" + "1" * 32


def outside_wait(queue, observation):
    return {"kind": "outside_fact", "queue": queue, "observation": observation}


def outside_digest(observation):
    return hashlib.sha256(observation.encode("utf-8")).hexdigest()


def entry_for(item, *, status="blocked", holder=WORKER, wait=None, seed="a", ident="b", title="Example"):
    view = {"item": item, "status": status, "rev": 2, "title": title, "holder": holder}
    if wait is not None:
        view["wait"] = wait
    seed_event = hashlib.sha256((seed + item).encode()).hexdigest()[:32]
    ident_value = hashlib.sha256((ident + item).encode()).hexdigest()[:32]
    return {"view": view, "item": item, "seed_event": seed_event, "id": ident_value}


def catalog_for(entries):
    return {
        "item_filter": None,
        "coverage_incomplete": False,
        "incomplete": [],
        "active": entries,
        "stale": [],
    }


class _ReadyOutsideCase(unittest.TestCase):
    def setUp(self):
        self.store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        self.reads = []

    def query(self, request, *, actor=OPERATOR):
        scope = request["query"].get("scope")
        self.reads.append((request["queue"], scope))
        return query_queue(self.store, request["queue"], actor,
                           query=request["query"], cursor=request.get("cursor"))

    def assert_scopes(self, *expected):
        self.assertEqual(self.reads, list(expected))
        self.reads.clear()

    def notice(self, observation, *, author="host", with_digest=True, **kwargs):
        body = {"body": observation}
        if with_digest:
            body["outside_fact_digest"] = outside_digest(observation)
        return self.store.append("notices", body, author, **kwargs)

    def proposal(self, observation, *, author="host", with_digest=True, **kwargs):
        body = {"title": "Idea", "body": observation}
        if with_digest:
            body["outside_fact_digest"] = outside_digest(observation)
        return self.store.append("proposals", body, author, **kwargs)

    def ready(self, entries, **kwargs):
        params = {"role": WORKER, "capacity_limit": 10, "queue_query": self.query,
                  "queue_declarations": DECLARATIONS}
        params.update(kwargs)
        return project_ready(catalog_for(entries), **params)


class DueTests(_ReadyOutsideCase):
    def test_single_due_host_notice_is_included_preserving_status_and_wait(self):
        wait = outside_wait("notices", "Release installed")
        row = self.notice("Release installed")
        before = self.store.delivered("notices", row["seq"], WORKER)
        result = self.ready([entry_for(WAITER, wait=wait)], outside_fact_budget=1)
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
        self.assert_scopes(("notices", {"field": "body.outside_fact_digest",
                                        "value": outside_digest("Release installed")}))
        self.assertEqual(self.store.delivered("notices", row["seq"], WORKER), before)

    def test_single_due_operator_proposal_for_held_doing_is_included(self):
        wait = outside_wait("proposals", "Ship it")
        row = self.proposal("Ship it", author="operator")
        result = self.ready(
            [entry_for(WAITER, status="doing", holder=WORKER, wait=wait)],
            outside_fact_budget=1,
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["status"], "doing")
        self.assertEqual(result["items"][0]["wait"], wait)
        self.assert_scopes(("proposals", {"field": "body.outside_fact_digest",
                                          "value": outside_digest("Ship it")}))
        self.assertEqual(result["items"][0]["id"], WAITER)
        _ = row

    def test_due_does_not_spend_replay_budget(self):
        wait = outside_wait("notices", "Release installed")
        self.notice("Release installed")
        # The object-wait budget is irrelevant to an outside-fact candidate.
        result = self.ready([entry_for(WAITER, wait=wait)],
                            outside_fact_budget=1, replay_budget=0)
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["total"], 1)


class UnknownTests(_ReadyOutsideCase):
    def test_no_match_is_unsupported_not_pending(self):
        wait = outside_wait("notices", "Release installed")
        self.notice("Other text")
        result = self.ready([entry_for(WAITER, wait=wait)], outside_fact_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 0)
        self.assertEqual(result["items"], [])

    def test_role_authored_match_is_unknown(self):
        self.proposal("Ship it", author="role:worker")
        wait = outside_wait("proposals", "Ship it")
        result = self.ready([entry_for(OTHER, wait=wait)], outside_fact_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_removed_match_is_unknown(self):
        wait = outside_wait("notices", "Release installed")
        live = self.notice("Release installed")
        real = self.query
        def with_tombstone(request, *, actor=OPERATOR):
            page = real(request, actor=actor)
            if request["queue"] == "notices":
                page = dict(page, rows=[dict(row, removed=True,
                                            **{"body.body": None, "body.outside_fact_digest": None}) if row["id"] == live["id"] else row
                                       for row in page["rows"]])
            return page
        result = project_ready(
            catalog_for([entry_for(WAITER, wait=wait)]),
            role=WORKER, capacity_limit=10, queue_query=with_tombstone,
            queue_declarations=DECLARATIONS, outside_fact_budget=1,
        )
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["items"], [])

    def test_delayed_match_is_unknown(self):
        wait = outside_wait("notices", "Release installed")
        self.notice("Release installed", deliver_at="2099-01-01T00:00:00+00:00")
        result = self.ready([entry_for(WAITER, wait=wait)], outside_fact_budget=1)
        self.assertEqual(result["items"], [])
        self.assertEqual(result["unsupported_count"], 1)

    def test_ambiguous_pair_is_unknown(self):
        wait = outside_wait("notices", "Release installed")
        self.notice("Release installed")
        self.notice("Release installed")
        result = self.ready([entry_for(WAITER, wait=wait)], outside_fact_budget=1)
        self.assertEqual(result["items"], [])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)

    def test_unsupported_queue_is_unknown_without_promotion(self):
        wait = outside_wait("questions", "Release installed")
        result = self.ready([entry_for(WAITER, wait=wait)], outside_fact_budget=1)
        self.assertEqual(result["items"], [])
        self.assertEqual(result["unsupported_count"], 1)
        # Unsupported declaration performs no queue query.
        self.assert_scopes()

    def test_only_unsupported_needs_no_budget_or_query(self):
        unsupported = outside_wait("questions", "Release installed")
        open_id = "wi_" + "a" * 32
        open_entry = entry_for(open_id, status="open", holder=WORKER,
                               wait=None, seed="open", ident="open")
        entries = [entry_for(WAITER, wait=unsupported), open_entry]
        for budget in (None, 0):
            for query in (self.query, None):
                kwargs = {"queue_query": query}
                if budget is not None:
                    kwargs["outside_fact_budget"] = budget
                result = self.ready(entries, **kwargs)
                self.assertFalse(result["coverage_complete"])
                self.assertEqual(result["unsupported_count"], 1)
                self.assertEqual(result["total"], 1)
                self.assertEqual([item["id"] for item in result["items"]], [open_id])
                self.assert_scopes()

    def test_unsupported_queue_does_not_consume_budget(self):
        self.notice("Release installed")
        unsupported = outside_wait("questions", "Release installed")
        valid = outside_wait("notices", "Release installed")
        # OTHER sorts before WAITER; input order is reversed to prove the
        # unsupported declaration reserves no budget unit for itself.
        entries = [
            entry_for(WAITER, wait=valid, seed="valid", ident="valid"),
            entry_for(OTHER, wait=unsupported, seed="bad", ident="bad"),
        ]
        result = self.ready(entries, outside_fact_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual([item["id"] for item in result["items"]], [WAITER])
        self.assertEqual(result["items"][0]["wait"], valid)
        self.assert_scopes(("notices", {"field": "body.outside_fact_digest",
                                        "value": outside_digest("Release installed")}))

    def test_malformed_observation_is_unsupported(self):
        wait = {"kind": "outside_fact", "queue": "notices", "observation": "   "}
        result = self.ready([entry_for(WAITER, wait=wait)], outside_fact_budget=1)
        self.assertEqual(result["items"], [])
        self.assertEqual(result["unsupported_count"], 1)
        self.assert_scopes()

    def test_malformed_before_due_does_not_starve_budget(self):
        self.notice("Release installed")
        malformed = {"kind": "outside_fact", "queue": "notices", "observation": "   "}
        valid = outside_wait("notices", "Release installed")
        # OTHER sorts before WAITER; input order is reversed to prove the
        # pre-scan reserves no budget unit for the malformed candidate.
        entries = [
            entry_for(WAITER, wait=valid, seed="valid", ident="valid"),
            entry_for(OTHER, wait=malformed, seed="bad", ident="bad"),
        ]
        result = self.ready(entries, outside_fact_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual([item["id"] for item in result["items"]], [WAITER])
        self.assertEqual(result["items"][0]["wait"], valid)
        self.assert_scopes(("notices", {"field": "body.outside_fact_digest",
                                        "value": outside_digest("Release installed")}))

    def test_only_malformed_needs_no_budget_or_query(self):
        malformed = {"kind": "outside_fact", "queue": "notices", "observation": "   "}
        result = self.ready([entry_for(WAITER, wait=malformed)])
        self.assertEqual(result["items"], [])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertFalse(result["coverage_complete"])
        self.assert_scopes()

    def test_oversized_stored_wait_is_unsupported_before_budget_or_query(self):
        wait = outside_wait("notices", "Release installed")
        wait["extra"] = "x" * 5000
        self.notice("Release installed")
        open_id = "wi_" + "a" * 32
        open_entry = entry_for(open_id, status="open", holder=WORKER,
                               wait=None, seed="open", ident="open")
        result = self.ready([entry_for(WAITER, wait=wait), open_entry])
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertEqual(result["total"], 1)
        self.assertEqual([item["id"] for item in result["items"]], [open_id])
        self.assert_scopes()

    def test_body_mismatch_is_unknown(self):
        # Stored digest does not match verbatim body text.
        self.store.append("notices",
                          {"body": "Release installed",
                           "outside_fact_digest": outside_digest("Other text")},
                          "host")
        wait = outside_wait("notices", "Release installed")
        result = self.ready([entry_for(WAITER, wait=wait)], outside_fact_budget=1)
        self.assertEqual(result["items"], [])
        self.assertEqual(result["unsupported_count"], 1)

    def test_unavailable_evidence_is_unsupported(self):
        wait = outside_wait("notices", "Release installed")
        self.notice("Release installed")

        def failing(request):
            raise RuntimeError("boom")

        result = project_ready(
            catalog_for([entry_for(WAITER, wait=wait)]),
            role=WORKER, capacity_limit=10, queue_query=failing,
            queue_declarations=DECLARATIONS, outside_fact_budget=1,
        )
        self.assertEqual(result["items"], [])
        self.assertEqual(result["unsupported_count"], 1)
        self.assertFalse(result["coverage_complete"])


class BudgetTests(_ReadyOutsideCase):
    def test_missing_budget_raises_when_outside_wait_present(self):
        wait = outside_wait("notices", "hello")
        with self.assertRaises(ConversionError):
            self.ready([entry_for(WAITER, wait=wait)])
        with self.assertRaises(ConversionError):
            self.ready([entry_for(WAITER, wait=wait)], outside_fact_budget=0)

    def test_missing_queue_declarations_raises(self):
        wait = outside_wait("notices", "hello")
        with self.assertRaises(ConversionError):
            project_ready(
                catalog_for([entry_for(WAITER, wait=wait)]),
                role=WORKER, capacity_limit=10, queue_query=self.query,
                queue_declarations=None, outside_fact_budget=1,
            )

    def test_invisible_wait_needs_no_budget_or_query(self):
        wait = outside_wait("notices", "Release installed")
        self.notice("Release installed")
        # Holder differs, so the candidate is invisible and never evaluated.
        result = self.ready(
            [entry_for(WAITER, holder="role:other", wait=wait)],
        )
        self.assertTrue(result["coverage_complete"])
        self.assertEqual(result["items"], [])
        self.assertEqual(result["total"], 0)
        self.assert_scopes()

    def test_exhaustion_leaves_lower_priority_unsupported_while_no_wait_kept(self):
        self.notice("Alpha")
        self.notice("Beta")
        first = "wi_" + "00" * 16
        second = "wi_" + "ff" * 16
        open_entry = entry_for("wi_" + "aa" * 16, status="open", holder=WORKER,
                               wait=None, seed="open", ident="open")
        # Open entries have no wait; they sort after blocked and are kept.
        entries = [
            entry_for(second, wait=outside_wait("notices", "Beta"), seed="s2", ident="i2"),
            entry_for(first, wait=outside_wait("notices", "Alpha"), seed="s1", ident="i1"),
            open_entry,
        ]
        result = self.ready(entries, outside_fact_budget=1)
        self.assertFalse(result["coverage_complete"])
        self.assertEqual(result["unsupported_count"], 1)
        ids = sorted(item["id"] for item in result["items"])
        self.assertIn(first, ids)
        self.assertIn("wi_" + "aa" * 16, ids)
        self.assertNotIn(second, ids)
        # Only one outside-fact query ran, for the highest-priority waiter.
        self.assertEqual(len(self.reads), 1)
        self.assertEqual(self.reads[0][0], "notices")

    def test_object_and_outside_budgets_are_independent(self):
        # An object wait still requires replay_budget even with outside budget.
        object_wait = {"kind": "object_resolved",
                       "subject": {"type": "work_item", "id": OTHER}}
        outside = outside_wait("notices", "Release installed")
        self.notice("Release installed")
        entries = [entry_for(WAITER, wait=outside, seed="o", ident="o"),
                   entry_for(THIRD, wait=object_wait, seed="b", ident="b")]
        with self.assertRaises(ConversionError):
            self.ready(entries, outside_fact_budget=1)
        with self.assertRaises(ConversionError):
            from work_ready import project_ready as pr
            import sys as _sys
            # Provide object budget but omit outside budget.
            # Need a minimal work thread for the object waiter; use empty query
            # that fails closed so the call still raises for missing outside budget first
            # in the pre-scan validation (no queries run before validation).
            pr(catalog_for(entries), role=WORKER, capacity_limit=10,
               queue_query=self.query, schema=QUEUES["work"]["schema"],
               queue_declarations=DECLARATIONS, replay_budget=1)


if __name__ == "__main__":
    unittest.main()
