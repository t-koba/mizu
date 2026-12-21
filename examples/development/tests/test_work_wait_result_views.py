"""Read-only wait-result candidates never deliver or mutate work."""
import io
import json
import sys
import tempfile
import tomllib
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT.parents[1] / "tests"), str(DEVELOPMENT), *sys.path]):
    from support import select_work_config
    from mizu_development import work_view
    from mizu_development.work_wait_result_views import observe_wait_results
    from mizu_development.work_wait_results import ACK_QUEUE, QUEUE, build_result
    from mizu_development.work_records import ConversionError
    from mizu.fs import canonical, digest
    from mizu.kernel import QueueStore, parse_queues
    from mizu.kernel.queue_query import query_queue
    from mizu.message_acks import Source

QUEUES = tomllib.loads((DEVELOPMENT / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
DECLARATIONS = parse_queues(QUEUES)
WORKER = "role:worker"
UNBOUND_DELIVERY = {"delivery_schema": 1, "delivery": "null\n"}
OPERATOR = "operator"
WAITER = "wi_" + "f" * 32
OTHER = "wi_" + "0" * 32


def ci_wait():
    return {"kind": "ci"}


def publication_ci_wait():
    return {"kind": "publication_ci", "snapshot_relation": "exact"}


class _Case(unittest.TestCase):
    def reset_store(self):
        self.store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        self.reads = []
        self.rows = []

    def setUp(self):
        self.reset_store()

    def append(self, *args, **kwargs):
        if (len(args) >= 2 and args[0] == "work" and isinstance(args[1], dict)
                and args[1].get("kind") == "transition"):
            body = dict(args[1])
            body.setdefault("delivery_schema", 1)
            body.setdefault("delivery", "null\n")
            args = (args[0], body, *args[2:])
        row = self.store.append(*args, **kwargs)
        if (isinstance(row, dict) and isinstance(row.get("queue"), str)
                and type(row.get("seq")) is int):
            self.rows.append((row["queue"], row["seq"]))
        return row

    def query(self, request, *, actor=OPERATOR):
        self.reads.append((request["queue"], request["query"].get("scope")))
        return query_queue(self.store, request["queue"], actor,
                           query=request["query"], cursor=request.get("cursor"))

    def waiting(self, item, wait, *, status="blocked", holder=WORKER, rev=2):
        seed = self.append("work", {"item": item, "title": "Example", "kind": "item",
                                     "rev": 1, "status": "open"}, WORKER)
        transition = self.append("work", {"item": item, "title": "Example", "kind": "transition",
                                          "rev": rev, "status": status,
                                          **({"holder": holder} if holder is not None else {})},
                                 WORKER, refs=[seed["id"]])
        # For rev>2 tests the caller builds its own chain; this helper covers rev 2.
        return self.append("work", {"item": item, "title": "Example", "kind": "wait",
                                     "rev": rev, "status": status,
                                     "body": json.dumps(wait)},
                           WORKER, refs=[transition["id"]])

    def result(self, event, kind="ci", detail=None):
        return self.append(QUEUE, actor="host",
                           **build_result(kind, event, holder=WORKER,
                                          observed_at="2026-01-01T00:00:00+00:00",
                                          detail={"seen": True} if detail is None else detail))

    def ack(self, candidate):
        binding = Source(QUEUE, candidate["id"], digest(canonical(candidate["body"])),
                         digest(canonical(candidate["refs"])), ACK_QUEUE)
        token = binding.token("worker")
        self.assertTrue(binding.append(self.store, "worker", token))
        page = query_queue(self.store, ACK_QUEUE, OPERATOR, query={
            "scope": {"field": "body.source_id", "value": candidate["id"]},
            "select": ["seq", "queue", "id"], "limit": 1,
        })
        self.assertEqual(len(page["rows"]), 1)
        row = page["rows"][0]
        self.assertEqual(row["id"], token[:32])
        self.rows.append((row["queue"], row["seq"]))
        return row

    def delivered_snapshot(self):
        return {
            (queue, seq, principal): self.store.delivered(queue, seq, principal)
            for queue, seq in self.rows
            for principal in (OPERATOR, WORKER)
            if not (queue == ACK_QUEUE and principal == WORKER)
        }


class GrantTests(unittest.TestCase):
    def test_operator_read_access_does_not_expand_append_grant(self):
        queue = DECLARATIONS[QUEUE]
        self.assertIn(OPERATOR, queue.read)
        self.assertIn(WORKER, queue.read)
        self.assertEqual(queue.write, ("host",))
        self.assertNotIn(OPERATOR, queue.write)
        # Removal is a separate, pre-existing grant; the diagnostic never uses it.
        self.assertIn(OPERATOR, queue.remove)

    def test_ack_queue_grants_support_operator_inspection(self):
        queue = DECLARATIONS[ACK_QUEUE]
        self.assertIn(OPERATOR, queue.read)
        self.assertIn("host", queue.read)
        self.assertNotIn(WORKER, queue.read)
        self.assertEqual(queue.write, ("host",))
        self.assertNotIn(OPERATOR, queue.write)
        self.assertNotIn(WORKER, queue.write)
        self.assertIn(OPERATOR, queue.remove)
        self.assertEqual(queue.query_indexes, ("ack_token", "source_id"))


class ValidTests(_Case):
    def test_single_candidate_is_reported_without_delivery(self):
        event = self.waiting(WAITER, ci_wait())
        row = self.result(event)
        before = self.delivered_snapshot()
        with patch.object(self.store, "message", wraps=self.store.message) as read:
            out = observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(read.call_count, 0)
        self.assertEqual(out["wait_event"], event["id"])
        self.assertEqual(out["wait_kind"], "ci")
        self.assertEqual(out["holder"], WORKER)
        self.assertEqual(out["coverage"], "exact_current_wait_event_only")
        self.assertFalse(out["source_truth_proved"])
        self.assertFalse(out["delivery_proved"])
        self.assertFalse(out["acknowledgement_proved"])
        self.assertFalse(out["resolution_proved"])
        self.assertFalse(out["historical_coverage_proved"])
        self.assertEqual(len(out["candidates"]), 1)
        cand = out["candidates"][0]
        self.assertEqual((cand["id"], cand["kind"]), (row["id"], "ci"))
        self.assertEqual(cand["observed_at"], "2026-01-01T00:00:00+00:00")
        self.assertEqual(cand["detail"], {"seen": True})
        # No live receipt is observed; false never proves non-acknowledgement.
        self.assertEqual(cand["acknowledgement"], {"status": "no_live_receipt_observed"})
        self.assertEqual(self.delivered_snapshot(), before)
        scopes = [scope for queue, scope in self.reads]
        self.assertIn({"field": "body.item", "value": WAITER}, scopes)
        self.assertIn({"field": "body.wait_event", "value": event["id"]}, scopes)
        self.assertTrue(all(queue in ("work", QUEUE, ACK_QUEUE, "work_lineage") for queue, _ in self.reads))
        result_scopes = [s for q, s in self.reads if q == QUEUE]
        self.assertEqual(result_scopes, [{"field": "body.wait_event", "value": event["id"]}] * len(result_scopes))
        ack_scopes = [s for q, s in self.reads if q == ACK_QUEUE]
        self.assertEqual(ack_scopes, [{"field": "body.source_id", "value": row["id"]}] * len(ack_scopes))
        self.assertTrue(ack_scopes)

    def test_live_receipt_is_reported_and_proved(self):
        from mizu_development.work_wait_results import query_current_candidates
        event = self.waiting(WAITER, ci_wait())
        row = self.result(event)
        pairs = query_current_candidates(self.query, event, holder=WORKER)
        self.assertEqual(len(pairs), 1)
        ack_row = self.ack(pairs[0][0])
        before = self.delivered_snapshot()
        with patch.object(self.store, "message", wraps=self.store.message) as read:
            out = observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(read.call_count, 0)
        self.assertTrue(out["acknowledgement_proved"])
        self.assertEqual(len(out["candidates"]), 1)
        cand = out["candidates"][0]
        self.assertEqual(cand["id"], row["id"])
        self.assertEqual(cand["acknowledgement"],
                         {"status": "live_receipt", "receipt": ack_row["id"], "principal": WORKER})
        self.assertEqual(self.delivered_snapshot(), before)

    def test_mixed_acknowledgements_are_not_proved(self):
        from mizu_development.work_wait_results import query_current_candidates
        event = self.waiting(WAITER, publication_ci_wait())
        first = self.append(QUEUE, actor="host",
                            **build_result("publication_recorded", event, holder=WORKER,
                                           observed_at="2026-01-01T00:00:00+00:00",
                                           detail={"n": 1}))
        second = self.append(QUEUE, actor="host",
                             **build_result("ci", event, holder=WORKER,
                                            observed_at="2026-01-02T00:00:00+00:00",
                                            detail={"n": 2}))
        pairs = query_current_candidates(self.query, event, holder=WORKER)
        by_id = {candidate["id"]: candidate for candidate, _ in pairs}
        self.ack(by_id[second["id"]])
        out = observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertFalse(out["acknowledgement_proved"])
        by_kind = {c["kind"]: c for c in out["candidates"]}
        self.assertEqual(by_kind["ci"]["acknowledgement"]["status"], "live_receipt")
        self.assertEqual(by_kind["ci"]["acknowledgement"]["principal"], WORKER)
        self.assertEqual(by_kind["publication_recorded"]["acknowledgement"],
                         {"status": "no_live_receipt_observed"})

    def test_empty_candidates_is_valid(self):
        self.waiting(WAITER, ci_wait())
        before = self.delivered_snapshot()
        out = observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(out["candidates"], [])
        # Empty coverage cannot prove acknowledgement; false proves nothing.
        self.assertFalse(out["acknowledgement_proved"])
        self.assertFalse([q for q, _ in self.reads if q == ACK_QUEUE])
        self.assertEqual(self.delivered_snapshot(), before)

    def test_multiple_kinds_are_all_listed(self):
        event = self.waiting(WAITER, publication_ci_wait())
        first = self.append(QUEUE, actor="host",
                                  **build_result("publication_recorded", event, holder=WORKER,
                                                 observed_at="2026-01-01T00:00:00+00:00",
                                                 detail={"n": 1}))
        second = self.append(QUEUE, actor="host",
                                   **build_result("ci", event, holder=WORKER,
                                                  observed_at="2026-01-02T00:00:00+00:00",
                                                  detail={"n": 2}))
        out = observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual([c["kind"] for c in out["candidates"]], ["ci", "publication_recorded"])
        self.assertEqual([c["id"] for c in out["candidates"]], [second["id"], first["id"]])
        by_kind = {c["kind"]: c for c in out["candidates"]}
        self.assertEqual(set(by_kind), {"ci", "publication_recorded"})
        self.assertEqual(by_kind["ci"]["id"], second["id"])
        self.assertEqual(by_kind["publication_recorded"]["id"], first["id"])
        self.assertEqual(by_kind["ci"]["detail"], {"n": 2})
        for cand in out["candidates"]:
            self.assertEqual(cand["acknowledgement"], {"status": "no_live_receipt_observed"})
        self.assertFalse(out["acknowledgement_proved"])
        ack_scopes = [s for q, s in self.reads if q == ACK_QUEUE]
        self.assertEqual(len(ack_scopes), 2)
        self.assertEqual(sorted(s["value"] for s in ack_scopes), sorted([first["id"], second["id"]]))
        self.assertTrue(all(s["field"] == "body.source_id" for s in ack_scopes))

    def test_stale_wait_event_results_are_not_returned(self):
        event = self.waiting(WAITER, ci_wait())
        stale = self.result(event)
        transition = self.append("work", {"item": WAITER, "title": "Example", "kind": "transition",
                                                "rev": 3, "status": "doing", "holder": WORKER},
                                       WORKER, refs=[event["id"]])
        current = self.append("work", {"item": WAITER, "title": "Example", "kind": "wait",
                                             "rev": 3, "status": "doing",
                                             "body": json.dumps(ci_wait())},
                                    WORKER, refs=[transition["id"]])
        out = observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(out["wait_event"], current["id"])
        self.assertEqual(out["candidates"], [])
        # The stale row exists but is outside the exact current scope.
        self.assertNotIn(stale["id"], [candidate["id"] for candidate in out["candidates"]])


class WaiterTests(_Case):
    def test_thread_absent_is_refused(self):
        with self.assertRaisesRegex(ConversionError, "thread absent"):
            observe_wait_results(self.query, WAITER, SCHEMA)

    def test_nonblocked_waiter_is_refused(self):
        self.append("work", {"item": WAITER, "title": "Example", "kind": "item",
                                   "rev": 1, "status": "open"}, WORKER)
        with self.assertRaisesRegex(ConversionError, "blocked/doing"):
            observe_wait_results(self.query, WAITER, SCHEMA)

    def test_unsupported_wait_kinds_are_refused(self):
        for wait in ({"kind": "code_change", "digest": "a" * 64},
                     {"kind": "object_resolved", "subject": {"type": "work_item", "id": OTHER}}):
            self.reset_store()
            self.waiting(WAITER, wait)
            with self.subTest(wait=wait["kind"]), self.assertRaisesRegex(ConversionError, "ci/publication_ci/proposal_merged"):
                observe_wait_results(self.query, WAITER, SCHEMA)

    def test_unheld_waiter_is_refused(self):
        event = self.waiting(WAITER, ci_wait())
        thread = work_view.project_thread(self.query, WAITER, SCHEMA)
        assert thread is not None
        tampered = {"item": {**thread["item"], "holder": "role:other"},
                    "events": thread["events"]}
        with patch.object(work_view, "project_thread", return_value=tampered):
            with self.assertRaisesRegex(ConversionError, "held worker holder"):
                observe_wait_results(self.query, WAITER, SCHEMA)
        # The stored thread itself remains held and readable.
        out = observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(out["holder"], WORKER)

    def test_tail_without_wait_is_refused(self):
        seed = self.append("work", {"item": WAITER, "title": "Example", "kind": "item",
                                          "rev": 1, "status": "open"}, WORKER)
        self.append("work", {"item": WAITER, "title": "Example", "kind": "transition",
                                   "rev": 2, "status": "doing", "holder": WORKER}, WORKER, refs=[seed["id"]])
        with self.assertRaisesRegex(ConversionError, "ci/publication_ci/proposal_merged|current wait event"):
            observe_wait_results(self.query, WAITER, SCHEMA)


class QueryFailureTests(_Case):
    SENTINEL = "synthetic_private_path_marker"

    def test_waiter_query_failure_hides_exception_detail(self):
        def fail(_request):
            raise OSError(self.SENTINEL)

        with self.assertRaises(ConversionError) as raised:
            observe_wait_results(fail, WAITER, SCHEMA)
        self.assertEqual(str(raised.exception), "wait-results waiter query unavailable")
        self.assertNotIn(self.SENTINEL, str(raised.exception))

    def test_result_query_failure_hides_exception_detail(self):
        self.event = self.waiting(WAITER, ci_wait())
        self.result(self.event)

        def fail(request):
            if request["queue"] == QUEUE:
                raise OSError(self.SENTINEL)
            return self.query(request)

        with self.assertRaises(ConversionError) as raised:
            observe_wait_results(fail, WAITER, SCHEMA)
        self.assertEqual(str(raised.exception), "wait result query unavailable")
        self.assertNotIn(self.SENTINEL, str(raised.exception))

    def test_ack_query_failure_hides_exception_detail(self):
        event = self.waiting(WAITER, ci_wait())
        self.result(event)

        def fail(request):
            if request["queue"] == ACK_QUEUE:
                raise OSError(self.SENTINEL)
            return self.query(request)

        with self.assertRaises(ConversionError) as raised:
            observe_wait_results(fail, WAITER, SCHEMA)
        self.assertEqual(str(raised.exception), "wait result acknowledgement query unavailable")
        self.assertNotIn(self.SENTINEL, str(raised.exception))

    def test_common_query_exception_types_are_sanitized(self):
        failures = (ValueError, TypeError, RecursionError, ConversionError)
        paths = (("work", "wait-results waiter query unavailable"),
                 (QUEUE, "wait result query unavailable"),
                 (ACK_QUEUE, "wait result acknowledgement query unavailable"))
        for exception_type in failures:
            for failed_queue, expected in paths:
                with self.subTest(exception=exception_type.__name__, queue=failed_queue):
                    self.reset_store()
                    if failed_queue != "work":
                        event = self.waiting(WAITER, ci_wait())
                        self.result(event)

                    def fail(request):
                        if request["queue"] == failed_queue:
                            raise exception_type(self.SENTINEL)
                        return self.query(request)

                    with self.assertRaises(ConversionError) as raised:
                        observe_wait_results(fail, WAITER, SCHEMA)
                    self.assertEqual(str(raised.exception), expected)
                    self.assertNotIn(self.SENTINEL, str(raised.exception))


class PageTests(_Case):
    def setUp(self):
        super().setUp()
        self.event = self.waiting(WAITER, ci_wait())
        self.row = self.result(self.event)

    def test_malformed_pages_are_refused_without_delivery(self):
        cases = ({"view_at": "bad"}, {"pending": True}, {"more": True}, {"rows": []},
                 {"repeat_cursor": True}, {"repeat_row": True}, {"count_wrong": True},
                 {"scope_mismatch": True}, {"bad_row": True})
        for changes in cases:
            before = self.delivered_snapshot()

            def changed(request):
                page = query_queue(self.store, request["queue"], OPERATOR,
                                   query=request["query"], cursor=request.get("cursor"))
                if request["queue"] != QUEUE:
                    return page
                if "view_at" in changes:
                    return {**page, "view_at": changes["view_at"]}
                if "pending" in changes:
                    return {**page, "pending": changes["pending"]}
                if "more" in changes:
                    return {**page, "more": changes["more"]}
                if "rows" in changes:
                    return {**page, "rows": changes["rows"]}
                if "repeat_cursor" in changes:
                    return {**page, "next": "cursor-x", "pending": True,
                            "more": None, "count": None}
                if "repeat_row" in changes:
                    return {**page, "rows": page["rows"] + page["rows"]}
                if "count_wrong" in changes:
                    return {**page, "count": 999}
                if "scope_mismatch" in changes:
                    row = dict(page["rows"][0])
                    body = dict(row["message"]["body"])
                    body["wait_event"] = "0" * 32
                    row["message"] = {"body": body, "refs": row["message"]["refs"]}
                    return {**page, "rows": [row]}
                if "bad_row" in changes:
                    row = dict(page["rows"][0])
                    row["author"] = WORKER
                    return {**page, "rows": [row]}
                return page

            with self.subTest(changes=changes):
                with self.assertRaises(ConversionError):
                    observe_wait_results(changed, WAITER, SCHEMA)
                self.assertEqual(self.delivered_snapshot(), before)

    def test_duplicate_kind_is_refused(self):
        self.append(QUEUE, actor="host",
                    **build_result("ci", self.event, holder=WORKER,
                                   observed_at="2026-01-03T00:00:00+00:00",
                                   detail={"extra": True}))
        before = self.delivered_snapshot()
        with self.assertRaisesRegex(ConversionError, "duplicate live wait result kind"):
            observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(self.delivered_snapshot(), before)

    def test_inconsistent_view_is_refused(self):
        self.reset_store()
        event = self.waiting(WAITER, {"kind": "publication_ci", "snapshot_relation": "exact"})
        self.append(QUEUE, actor="host",
                          **build_result("publication_recorded", event, holder=WORKER,
                                         observed_at="2026-01-01T00:00:00+00:00",
                                         detail={"n": 1}))
        self.append(QUEUE, actor="host",
                          **build_result("ci", event, holder=WORKER,
                                         observed_at="2026-01-02T00:00:00+00:00",
                                         detail={"n": 2}))
        calls = []
        def flip(request):
            page = self.query(request)
            if request["queue"] == QUEUE and request.get("cursor") is not None:
                calls.append(request)
                return {**page, "view_at": "2999-01-01T00:00:00+00:00"}
            return page
        with patch("mizu_development.work_wait_results._PAGE_SIZE", 1):
            with self.assertRaisesRegex(ConversionError, "inconsistent"):
                observe_wait_results(flip, WAITER, SCHEMA)
        self.assertTrue(calls)

    def test_page_bound_is_enforced(self):
        with patch("mizu_development.work_wait_results._MAX_PAGES", 0):
            with self.assertRaisesRegex(ConversionError, "exceeds 0 pages"):
                observe_wait_results(self.query, WAITER, SCHEMA)

    def test_no_delivery_side_effects(self):
        before = self.delivered_snapshot()
        with patch.object(self.store, "message", wraps=self.store.message) as read:
            observe_wait_results(self.query, WAITER, SCHEMA)
            self.assertEqual(read.call_count, 0)
        self.assertEqual(self.delivered_snapshot(), before)


class AckTests(_Case):
    def setUp(self):
        super().setUp()
        from mizu_development.work_wait_results import query_current_candidates
        self.event = self.waiting(WAITER, ci_wait())
        self.row = self.result(self.event)
        pairs = query_current_candidates(self.query, self.event, holder=WORKER)
        self.assertEqual(len(pairs), 1)
        self.candidate = pairs[0][0]
        self.reads.clear()

    def test_removed_ack_refuses_entire_output(self):
        ack_row = self.ack(self.candidate)
        before = self.delivered_snapshot()
        self.store.remove(ack_row["id"], "host")
        with self.assertRaisesRegex(ConversionError, "removed wait result acknowledgement"):
            observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(self.delivered_snapshot(), before)

    def test_malformed_ack_pages_are_refused_without_delivery(self):
        self.ack(self.candidate)
        cases = ({"view_at": "bad"}, {"pending": True}, {"more": True},
                 {"count_wrong": True}, {"repeat_cursor": True}, {"repeat_row": True},
                 {"scope_mismatch": True}, {"bad_row": True}, {"bad_at": True},
                 {"delayed": True}, {"bad_token": True},
                 {"bad_refs": True}, {"bad_principal": True})
        for changes in cases:
            before = self.delivered_snapshot()

            def changed(request):
                page = query_queue(self.store, request["queue"], OPERATOR,
                                   query=request["query"], cursor=request.get("cursor"))
                if request["queue"] != ACK_QUEUE:
                    return page
                if "view_at" in changes:
                    return {**page, "view_at": changes["view_at"]}
                if "pending" in changes:
                    return {**page, "pending": changes["pending"]}
                if "more" in changes:
                    return {**page, "more": changes["more"]}
                if "count_wrong" in changes:
                    return {**page, "count": 999}
                if "repeat_cursor" in changes:
                    return {**page, "next": "cursor-x", "pending": True,
                            "more": None, "count": None}
                if "repeat_row" in changes:
                    return {**page, "rows": page["rows"] + page["rows"]}
                if "scope_mismatch" in changes:
                    row = dict(page["rows"][0])
                    body = dict(row["message"]["body"])
                    body["source_id"] = "0" * 32
                    row["message"] = {"body": body, "refs": row["message"]["refs"]}
                    return {**page, "rows": [row]}
                if "bad_row" in changes:
                    row = dict(page["rows"][0])
                    row["author"] = WORKER
                    return {**page, "rows": [row]}
                if "bad_at" in changes:
                    row = dict(page["rows"][0])
                    row["at"] = "invalid"
                    return {**page, "rows": [row]}
                if "delayed" in changes:
                    row = dict(page["rows"][0])
                    row["deliver_at"] = "2000-01-01T00:00:00+00:00"
                    return {**page, "rows": [row]}
                if "bad_token" in changes:
                    row = dict(page["rows"][0])
                    body = dict(row["message"]["body"])
                    body["ack_token"] = "c" * 64
                    row["message"] = {"body": body, "refs": row["message"]["refs"]}
                    return {**page, "rows": [row]}
                if "bad_refs" in changes:
                    row = dict(page["rows"][0])
                    row["message"] = {"body": row["message"]["body"], "refs": []}
                    return {**page, "rows": [row]}
                if "bad_principal" in changes:
                    row = dict(page["rows"][0])
                    body = dict(row["message"]["body"])
                    body["principal"] = "role:other"
                    row["message"] = {"body": body, "refs": row["message"]["refs"]}
                    return {**page, "rows": [row]}
                return page

            with self.subTest(changes=changes):
                with patch.object(self.store, "message", wraps=self.store.message) as read:
                    with self.assertRaises(ConversionError):
                        observe_wait_results(changed, WAITER, SCHEMA)
                    self.assertEqual(read.call_count, 0)
                self.assertEqual(self.delivered_snapshot(), before)

    def test_forged_live_ack_is_refused(self):
        forged = {"source_queue": QUEUE, "source_id": self.row["id"],
                  "source_digest": "c" * 64, "source_refs_digest": "d" * 64,
                  "ack_token": "e" * 64, "principal": WORKER}
        self.append(ACK_QUEUE, forged, "host", id="f" * 32, refs=[self.row["id"]])
        before = self.delivered_snapshot()
        with self.assertRaises(ConversionError):
            observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(self.delivered_snapshot(), before)

    def test_duplicate_live_ack_is_refused(self):
        self.ack(self.candidate)

        def duplicated(request):
            page = self.query(request)
            if request["queue"] == ACK_QUEUE:
                return {**page, "rows": page["rows"] + page["rows"]}
            return page

        with self.assertRaisesRegex(ConversionError, "duplicate|order or identity"):
            observe_wait_results(duplicated, WAITER, SCHEMA)

    def test_unexhausted_ack_query_is_refused(self):
        self.ack(self.candidate)
        with patch("mizu_development.work_wait_results._MAX_PAGES", 0):
            # The result query already exceeds the bound; isolate the ack bound
            # through the shared helper on the exact candidate.
            from mizu_development.work_wait_results import query_ack_receipt
            with self.assertRaisesRegex(ValueError, "exceeds 0 pages"):
                query_ack_receipt(self.query, self.candidate)
        before = self.delivered_snapshot()
        with patch("mizu_development.work_wait_results._MAX_PAGES", 0):
            with self.assertRaisesRegex(ConversionError, "exceeds 0 pages"):
                observe_wait_results(self.query, WAITER, SCHEMA)
        self.assertEqual(self.delivered_snapshot(), before)

    def test_inconsistent_ack_view_is_refused(self):
        self.ack(self.candidate)
        # Forge a second live row for the same candidate so the ack query paginates.
        forged = {"source_queue": QUEUE, "source_id": self.row["id"],
                  "source_digest": "c" * 64, "source_refs_digest": "d" * 64,
                  "ack_token": "e" * 64, "principal": WORKER}
        self.append(ACK_QUEUE, forged, "host", id="e" * 32, refs=[self.row["id"]])
        calls = []

        def flip(request):
            page = self.query(request)
            if request["queue"] == ACK_QUEUE and request.get("cursor") is not None:
                calls.append(request)
                return {**page, "view_at": "2999-01-01T00:00:00+00:00"}
            return page

        with patch("mizu_development.work_wait_results._PAGE_SIZE", 1):
            with self.assertRaisesRegex(ConversionError, "inconsistent"):
                observe_wait_results(flip, WAITER, SCHEMA)
        self.assertTrue(calls)

    def test_ack_query_scope_and_no_side_effects(self):
        self.ack(self.candidate)
        before = self.delivered_snapshot()
        with patch.object(self.store, "message", wraps=self.store.message) as read, \
                patch.object(self.store, "append", wraps=self.store.append) as appended, \
                patch.object(self.store, "remove", wraps=self.store.remove) as removed:
            out = observe_wait_results(self.query, WAITER, SCHEMA)
            self.assertEqual(read.call_count, 0)
            self.assertEqual(appended.call_count, 0)
            self.assertEqual(removed.call_count, 0)
        self.assertTrue(out["acknowledgement_proved"])
        self.assertEqual(self.delivered_snapshot(), before)
        ack_queries = [req for req in self.reads if req[0] == ACK_QUEUE]
        self.assertTrue(ack_queries)
        for queue, scope in ack_queries:
            self.assertEqual(scope, {"field": "body.source_id", "value": self.row["id"]})
        # Only exact body.source_id scopes on the ack queue; never message_read.
        self.assertTrue(all(queue in ("work", QUEUE, ACK_QUEUE, "work_lineage") for queue, _ in self.reads))


class CliTests(unittest.TestCase):
    def setUp(self):
        select_work_config(self)

    def test_parser_exposes_flag(self):
        args = work_view.parser().parse_args(["sample", "--item", WAITER, "--wait-results"])
        self.assertTrue(args.wait_results)

    def test_cli_requires_item_and_rejects_combinations(self):
        self.assertEqual(work_view.main(["sample", "--wait-results"]), 1)
        for extra in (["--catalog"], ["--status", "open"], ["--deliveries"],
                      ["--pages", "2"], ["--object-wait-liveness"], ["--object-wait-resolution-plan"]):
            with self.subTest(extra=extra):
                self.assertEqual(work_view.main(["sample", "--item", WAITER, "--wait-results", *extra]), 1)

    def run_cli(self, store, extra, *, item=WAITER):
        fake_project = type("FakeProject", (), {})()
        fake_project.config = type("Config", (), {"queues": DECLARATIONS})()
        fake_project.settings = {}
        fake_project.kernel_queues = store
        fake_project.snapshots = type("Snapshots", (), {"binding": staticmethod(lambda key: (_ for _ in ()).throw(AssertionError("unused")))})()
        with patch("mizu.project.Project", return_value=fake_project), \
             patch("mizu.config.load", return_value=object()), \
             patch.object(work_view, "declaration", return_value=SCHEMA):
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = work_view.main(["sample", "--item", item, *extra])
            return code, (json.loads(buf.getvalue()) if code == 0 else None)

    def waiting(self, store, wait):
        seed = store.append("work", {"item": WAITER, "title": "Example", "kind": "item",
                                     "rev": 1, "status": "open"}, WORKER)
        transition = store.append("work", {"item": WAITER, "title": "Example", "kind": "transition",
                                           "rev": 2, "status": "blocked", **UNBOUND_DELIVERY,
                                           "holder": WORKER},
                                  WORKER, refs=[seed["id"]])
        event = store.append("work", {"item": WAITER, "title": "Example", "kind": "wait",
                                      "rev": 2, "status": "blocked", "body": json.dumps(wait)},
                             WORKER, refs=[transition["id"]])
        return event, (seed, transition, event)

    @staticmethod
    def delivered_snapshot(store, rows):
        return {(row["queue"], row["seq"], principal):
                store.delivered(row["queue"], row["seq"], principal)
                for row in rows for principal in (OPERATOR, WORKER)
                if not (row["queue"] == ACK_QUEUE and principal == WORKER)}

    def test_cli_reports_candidates_without_writing(self):
        store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        event, work_rows = self.waiting(store, ci_wait())
        row = store.append(QUEUE, actor="host",
                           **build_result("ci", event, holder=WORKER,
                                          observed_at="2026-01-01T00:00:00+00:00",
                                          detail={"seen": True}))
        before = self.delivered_snapshot(store, [*work_rows, row])
        code, output = self.run_cli(store, ["--wait-results"])
        self.assertEqual(code, 0)
        self.assertEqual(output["project"], "sample")
        results = output["wait_results"]
        self.assertEqual(results["wait_event"], event["id"])
        self.assertEqual([c["id"] for c in results["candidates"]], [row["id"]])
        self.assertEqual(results["candidates"][0]["detail"], {"seen": True})
        self.assertEqual(results["candidates"][0]["acknowledgement"],
                         {"status": "no_live_receipt_observed"})
        self.assertEqual(results["coverage"], "exact_current_wait_event_only")
        self.assertFalse(results["source_truth_proved"])
        self.assertFalse(results["delivery_proved"])
        self.assertFalse(results["acknowledgement_proved"])
        self.assertFalse(results["resolution_proved"])
        self.assertFalse(results["historical_coverage_proved"])
        self.assertEqual(self.delivered_snapshot(store, [*work_rows, row]), before)

    def test_cli_reports_live_receipt_without_writing(self):
        from mizu.fs import canonical as _canonical, digest as _digest
        from mizu.message_acks import Source as _Source
        store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        event, work_rows = self.waiting(store, ci_wait())
        row = store.append(QUEUE, actor="host",
                           **build_result("ci", event, holder=WORKER,
                                          observed_at="2026-01-01T00:00:00+00:00",
                                          detail={"seen": True}))
        binding = _Source(QUEUE, row["id"], _digest(_canonical(row["body"])),
                          _digest(_canonical(row["refs"])), ACK_QUEUE)
        token = binding.token("worker")
        self.assertTrue(binding.append(store, "worker", token))
        ack_row = store.message(token[:32], OPERATOR)
        before = self.delivered_snapshot(store, [*work_rows, row, ack_row])
        code, output = self.run_cli(store, ["--wait-results"])
        self.assertEqual(code, 0)
        results = output["wait_results"]
        self.assertTrue(results["acknowledgement_proved"])
        self.assertEqual(len(results["candidates"]), 1)
        cand = results["candidates"][0]
        self.assertEqual(cand["acknowledgement"],
                         {"status": "live_receipt", "receipt": ack_row["id"], "principal": WORKER})
        self.assertEqual(self.delivered_snapshot(store, [*work_rows, row, ack_row]), before)

    def test_cli_empty_and_refusal(self):
        store = QueueStore(Path(self.enterContext(tempfile.TemporaryDirectory())), DECLARATIONS)
        event, work_rows = self.waiting(store, ci_wait())
        before = self.delivered_snapshot(store, work_rows)
        code, output = self.run_cli(store, ["--wait-results"])
        self.assertEqual(code, 0)
        self.assertEqual(output["wait_results"]["candidates"], [])
        self.assertEqual(self.delivered_snapshot(store, work_rows), before)
        code, output = self.run_cli(store, ["--wait-results"], item=OTHER)
        self.assertEqual(code, 1)
        self.assertIsNone(output)


if __name__ == "__main__":
    unittest.main()
