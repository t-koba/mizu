"""Exercise the Stage-3 operator request path through authenticated queue reads."""
from copy import deepcopy
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import tomllib
import unittest
from unittest.mock import patch

import support  # noqa: F401 (puts src on the path)
from mizu.errors import Denied
from mizu.kernel import QueueStore, parse_queues
from mizu.kernel.queue_query import query_queue

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples" / "development"
with patch.object(sys, "path", [str(EXAMPLE), *sys.path]):
    import work_open_requests as requests
    import work_view

QUEUES = tomllib.loads((EXAMPLE / "queues.toml").read_text(encoding="utf-8"))["queues"]
SCHEMA = QUEUES["work"]["schema"]
ITEM = "wi_" + "f" * 32
WORKER = "role:worker"
ORIGIN = '"source-message"\n'
REASON = "  Résolved externally.\nKeep this text verbatim.  "
UNBOUND_DELIVERY = {"delivery_schema": 1, "delivery": "null\n"}
CONTENT = {"item": ITEM, "title": "Example", "body": "Description", "scope": "Accepted scope"}


def work_row(kind, rev, status, seq, **fields):
    body = {**CONTENT, "kind": kind, "rev": rev, "status": status,
            **(UNBOUND_DELIVERY if kind == "transition" else {}), **fields}
    return {"id": f"{seq:032x}", "seq": seq, "queue": "work", "body": body, "author": WORKER,
            "refs": [] if seq == 1 else [f"{seq - 1:032x}"]}


class OpenRequestsTest(unittest.TestCase):
    def setUp(self):
        self.store = QueueStore(Path(self.enterContext(TemporaryDirectory())), parse_queues(QUEUES))
        self.lookup = partial(self.store.message, actor=WORKER)
        self.rows = [
            work_row("item", 1, "open", 1, origin=ORIGIN),
            work_row("transition", 2, "blocked", 2, holder=WORKER),
            work_row("wait", 2, "blocked", 3, body='{"kind":"outside_fact"}'),
        ]
        for row in self.rows:
            self.store.append("work", row["body"], WORKER, refs=row["refs"], id=row["id"])

    def request(self, rev=2, request_id="b" * 32, item=ITEM):
        write = self.store.append(requests.REQUESTS, {"item": item, "expected_rev": rev, "reason": REASON},
                                  "operator", id=request_id)
        return self.lookup(write["id"])

    def thread(self, store=None):
        store = self.store if store is None else store
        lookup = partial(store.message, actor=WORKER)

        def query(args):
            return query_queue(store, args["queue"], WORKER,
                               query=args["query"], cursor=args.get("cursor"))
        return work_view.project_thread(query, ITEM, SCHEMA, message_lookup=lookup)

    def referrers(self, message_id, store=None):
        store = self.store if store is None else store
        rows, cursor = [], None
        while True:
            page = store.refs(message_id, "to", "operator", cursor=cursor)
            rows.extend(page["messages"])
            if not page["more"]:
                return rows
            cursor = page["next"]

    def test_delivered_request_is_discoverable_for_pre_append_recovery(self):
        request = self.request()
        page = self.store.read(requests.REQUESTS, WORKER, unit="worker-crashed-after-read")
        self.assertTrue(self.store.delivered(requests.REQUESTS, page["messages"][0]["seq"], WORKER))

        # A retry does not depend on queue_read's undelivered-only handoff.
        discovered = query_queue(self.store, requests.REQUESTS, WORKER, query={
            "scope": {"field": "body.item", "value": ITEM},
            "select": ["seq", "id", "author", "message"],
        })
        self.assertEqual([row["id"] for row in discovered["rows"]], [request["id"]])
        self.assertEqual(discovered["count"], None)  # count is opt-in
        recovered = self.lookup(discovered["rows"][0]["id"])
        self.assertEqual(recovered["body"], request["body"])
        transition, result = requests.plan_open_request(recovered, self.thread(), result=None)
        self.assertEqual(transition["refs"], [self.rows[-1]["id"], request["id"]])
        self.assertEqual(result["body"]["outcome"], "opened")

    def test_exact_apply_and_recovery(self):
        request = self.request()
        before = self.thread()
        transition, result = requests.plan_open_request(request, before, result=None)
        self.assertEqual(requests.plan_open_request(request, before, result=None), (transition, result))
        self.assertEqual(transition["refs"], [self.rows[-1]["id"], request["id"]])
        self.assertEqual(transition["body"], {**CONTENT, "kind": "transition", "rev": 3,
                                             "status": "open", **UNBOUND_DELIVERY,
                                             "reason": REASON})
        self.assertEqual(result["body"], {"request": request["id"], "item": ITEM,
                                         "expected_rev": 2, "outcome": "opened",
                                         "observed_rev": 2, "transition": transition["id"]})
        self.assertEqual(result["refs"], [request["id"], transition["id"]])
        self.assertEqual(result["id"], requests.result_id(request["id"]))
        self.assertEqual(len({transition["id"], result["id"], request["id"]}), 3)
        self.store.append("work", actor=WORKER, **transition)
        after = self.thread()
        self.assertEqual(after["item"], {**transition["body"], "origin": ORIGIN,
                                         "created_at": before["item"]["created_at"]})
        self.assertEqual(len(after["events"]), 4)

        # Interrupted after the transition; recover that result, even after later work.
        self.assertEqual(requests.plan_open_request(request, after, result=None), (None, result))
        self.store.append("work", {**CONTENT, "kind": "transition", "rev": 4,
                                   "status": "doing", **UNBOUND_DELIVERY,
                                   "holder": WORKER}, WORKER, refs=[transition["id"]])
        later = self.thread()
        self.assertEqual(requests.plan_open_request(request, later, result=None), (None, result))
        self.store.append(requests.RESULTS, actor=WORKER, **result)
        for actor in ("host", "operator"):
            self.assertEqual(self.store.message(result["id"], actor)["body"], result["body"])
        self.assertEqual(requests.plan_open_request(request, later, result=self.lookup(result["id"])),
                         (None, None))
        with self.assertRaisesRegex(requests.ConversionError, "only a refusal result"):
            requests.plan_request_retirement(request, self.lookup(result["id"]), later,
                                             self.referrers(request["id"]), refs_complete=True)
        self.assertEqual(self.lookup(result["id"])["body"], result["body"])
        self.assertEqual(self.lookup(request["id"])["body"], request["body"])
        self.assertEqual(self.thread(), later)
        self.assertEqual(requests.plan_open_request(request, later, result=self.lookup(result["id"])),
                         (None, None))

    def test_invalid_request_evidence_or_transition_is_not_replayable(self):
        request = self.request()
        transition, _ = requests.plan_open_request(request, self.thread(), result=None)
        row = self.store.append("work", actor=WORKER, **transition)
        for bad in (None, {**request, "removed": {}}, {**request, "author": "host"},
                    {**request, "id": "c" * 32},
                    {**request, "refs": [self.rows[0]["id"]]},
                    *({**request, "body": {**request["body"], **fields}} for fields in (
                        {"item": "wi_" + "e" * 32}, {"expected_rev": 1}, {"reason": "Changed"},
                        {"reason": " \n\t"}, {"reason": "a" * (requests.MAX_TEXT + 1)}))):
            with self.subTest(evidence=bad), self.assertRaises(requests.ConversionError):
                work_view.project([*self.rows, row], SCHEMA, message_lookup=lambda _: bad)
        for bad in ({**row, "refs": list(reversed(row["refs"]))},
                    {**row, "refs": [self.rows[1]["id"], request["id"]]},
                    {**row, "body": {**row["body"], "scope": "Changed"}},
                    {**row, "body": {**row["body"], "holder": WORKER}}):
            with self.subTest(event=bad), self.assertRaises(requests.ConversionError):
                work_view.project([*self.rows, bad], SCHEMA, message_lookup=self.lookup)

    def test_author_rules_are_unchanged(self):
        request = self.request()
        blocked = self.thread()
        with self.assertRaises(Denied):
            self.store.append(requests.REQUESTS, request["body"], WORKER)
        with self.assertRaisesRegex(requests.ConversionError, "authenticated.*operator"):
            requests.plan_open_request({**request, "author": WORKER}, blocked, result=None)
        transition, result = requests.plan_open_request(request, blocked, result=None)
        with self.assertRaises(Denied):
            self.store.append(requests.RESULTS, actor="operator", **result)
        self.store.append("work", actor="operator", **{**transition, "refs": transition["refs"][:1]})
        with self.assertRaisesRegex(requests.ConversionError, "live writer"):
            self.thread()

    def test_refusals_append_only_a_result(self):
        request = self.request(rev=1)
        blocked = self.thread()
        seed = self.rows[0]
        exhausted = [seed] + [work_row("transition", rev, "doing", rev,
                                         holder=WORKER, body=f"Revision {rev}")
                              for rev in range(2, 256)]
        exhausted.extend([work_row("transition", 256, "blocked", 256, holder=WORKER),
                          work_row("wait", 256, "blocked", 257, body='{"kind":"outside_fact"}')])
        for outcome, rev, thread in (
                ("missing", None, None), ("stale", 2, blocked),
                ("nonblocked", 1, {"item": seed["body"], "events": [(seed, seed["body"])]}),
                ("exhausted", 256, {"item": work_view.project(exhausted, SCHEMA)[0],
                                     "events": [(row, row["body"]) for row in exhausted]})):
            with self.subTest(outcome=outcome):
                transition, result = requests.plan_open_request(request, thread, result=None)
                self.assertIsNone(transition)
                self.assertEqual(result["body"], {"request": request["id"], "item": ITEM,
                                                  "expected_rev": 1, "outcome": outcome,
                                                  **({} if rev is None else {"observed_rev": rev})})
                self.assertEqual(result["refs"], [request["id"]])
        _, stale = requests.plan_open_request(request, blocked, result=None)
        self.store.append(requests.RESULTS, actor=WORKER, **stale)
        self.assertEqual(self.thread(), blocked)
        self.assertEqual(requests.plan_open_request(request, blocked, result=self.lookup(stale["id"])),
                         (None, None))

    def test_refusal_retirement_is_ordered_and_resumable(self):
        request = self.request(rev=1)
        thread = self.thread()
        _, refusal = requests.plan_open_request(request, thread, result=None)
        result = self.store.append(requests.RESULTS, actor=WORKER, **refusal)

        plan = requests.plan_request_retirement(
            request, result, thread, self.referrers(request["id"]), refs_complete=True)
        self.assertEqual(plan, (request["id"], result["id"]))
        self.store.remove(request["id"], "operator")
        request_tombstone = self.lookup(request["id"])
        self.assertEqual(request_tombstone["removed"]["by"], "operator")
        self.assertEqual(requests.plan_request_retirement(
            request_tombstone, self.lookup(result["id"]), thread,
            self.referrers(request["id"]), refs_complete=True), (result["id"],))
        self.assertEqual(self.thread(), thread)  # Retiring request evidence never changes work.
        self.store.remove(result["id"], "operator")
        self.assertEqual(self.thread(), thread)

        discovered = query_queue(self.store, requests.REQUESTS, WORKER, query={
            "scope": {"field": "body.item", "value": ITEM},
            "select": ["seq", "id", "message"],
        })
        self.assertEqual(len(discovered["rows"]), 1)
        self.assertEqual(discovered["rows"][0]["id"], request["id"])
        self.assertIsNone(discovered["rows"][0]["message"])

        missing = self.request(rev=1, request_id="c" * 32, item="wi_" + "e" * 32)
        _, missing_result = requests.plan_open_request(missing, None, result=None)
        missing_receipt = self.store.append(requests.RESULTS, actor=WORKER, **missing_result)
        self.assertEqual(requests.plan_request_retirement(
            missing, self.lookup(missing_receipt["id"]), None,
            self.referrers(missing["id"]), refs_complete=True),
            (missing["id"], missing_receipt["id"]))

    def test_request_retirement_refuses_success_or_uncertain_evidence(self):
        request = self.request()
        transition, success = requests.plan_open_request(request, self.thread(), result=None)
        self.store.append("work", actor=WORKER, **transition)
        thread = self.thread()
        self.store.append(requests.RESULTS, actor=WORKER, **success)
        result = self.lookup(success["id"])
        with self.assertRaisesRegex(requests.ConversionError, "only a refusal result"):
            requests.plan_request_retirement(
                request, result, thread, self.referrers(request["id"]), refs_complete=True)
        with self.assertRaisesRegex(requests.ConversionError, "live refusal result"):
            requests.plan_request_retirement(
                request, None, thread, self.referrers(request["id"]), refs_complete=True)
        self.assertEqual(self.lookup(request["id"])["body"], request["body"])
        self.assertEqual(self.thread(), thread)

        stale = self.request(rev=3, request_id="d" * 32)
        _, refusal = requests.plan_open_request(stale, thread, result=None)
        stale_result = self.store.append(requests.RESULTS, actor=WORKER, **refusal)
        stale_receipt = self.lookup(stale_result["id"])
        stale_refs = self.referrers(stale["id"])
        altered_referrer = {**stale_refs[0], "body": {**stale_refs[0]["body"], "outcome": "missing"}}
        with self.assertRaisesRegex(requests.ConversionError, "differs from the exact result"):
            requests.plan_request_retirement(
                stale, stale_receipt, thread, [altered_referrer], refs_complete=True)
        with self.assertRaisesRegex(requests.ConversionError, "thread is unavailable"):
            requests.plan_request_retirement(stale, stale_receipt, None, stale_refs,
                                             refs_complete=True)
        with self.assertRaisesRegex(requests.ConversionError, "complete incoming-reference"):
            requests.plan_request_retirement(stale, stale_receipt, thread, stale_refs,
                                             refs_complete=False)
        with self.assertRaisesRegex(requests.ConversionError, "successful work transition"):
            requests.plan_request_retirement(stale, stale_receipt, thread,
                [*stale_refs, {"id": "e" * 32, "queue": "work",
                               "refs": [stale["id"]]}], refs_complete=True)
        with self.assertRaisesRegex(requests.ConversionError, "does not prove the exact result"):
            requests.plan_request_retirement(stale, stale_receipt, thread, [], refs_complete=True)

    def test_legacy_results_replay_and_refusal_cleanup_survives_interruption(self):
        legacy_queues = deepcopy(QUEUES)
        legacy_queues[requests.RESULTS]["schema"].pop("item")
        legacy_queues[requests.RESULTS]["schema"].pop("expected_rev")
        legacy_queues[requests.REQUESTS]["remove"] = []
        legacy_queues[requests.REQUESTS].pop("operation_retain_days", None)
        legacy_queues[requests.RESULTS].pop("operation_retain_days", None)

        with TemporaryDirectory() as root:
            legacy_store = QueueStore(Path(root), parse_queues(legacy_queues))
            for row in self.rows:
                legacy_store.append("work", row["body"], WORKER,
                                    refs=row["refs"], id=row["id"])
            legacy_lookup = partial(legacy_store.message, actor=WORKER)

            successful = legacy_store.append(
                requests.REQUESTS,
                {"item": ITEM, "expected_rev": 2, "reason": REASON},
                "operator", id="b" * 32)
            request_id = successful["id"]
            transition, _ = requests.plan_open_request(
                legacy_lookup(request_id), self.thread(legacy_store), result=None)
            legacy_store.append("work", actor=WORKER, **transition)
            old_success = {"request": request_id, "outcome": "opened", "observed_rev": 2,
                           "transition": transition["id"]}
            success_row = legacy_store.append(
                requests.RESULTS, old_success, WORKER,
                refs=[request_id, transition["id"]], id=requests.result_id(request_id))

            refused = legacy_store.append(
                requests.REQUESTS,
                {"item": ITEM, "expected_rev": 3, "reason": REASON},
                "operator", id="c" * 32)
            _, refusal = requests.plan_open_request(
                legacy_lookup(refused["id"]), self.thread(legacy_store), result=None)
            self.assertEqual(refusal["body"]["outcome"], "nonblocked")
            legacy_refusal = {key: value for key, value in refusal["body"].items()
                              if key not in {"item", "expected_rev"}}
            refusal_row = legacy_store.append(
                requests.RESULTS, legacy_refusal, WORKER,
                refs=refusal["refs"], id=refusal["id"])

            store = QueueStore(Path(root), parse_queues(QUEUES))
            lookup = partial(store.message, actor=WORKER)
            thread = self.thread(store)
            self.assertEqual(requests.plan_open_request(
                lookup(request_id), thread, result=lookup(success_row["id"])), (None, None))
            self.assertEqual(lookup(success_row["id"])["body"], old_success)
            with self.assertRaisesRegex(requests.ConversionError, "exact work/request binding"):
                requests.plan_open_request(
                    lookup(request_id), thread,
                    result={**lookup(success_row["id"]),
                            "body": {**old_success, "item": ITEM, "expected_rev": 3}})
            with self.assertRaisesRegex(requests.ConversionError, "only a refusal result"):
                requests.plan_request_retirement(
                    lookup(request_id), lookup(success_row["id"]), thread,
                    self.referrers(request_id, store), refs_complete=True)

            self.assertEqual(requests.plan_open_request(
                lookup(refused["id"]), thread, result=lookup(refusal_row["id"])), (None, None))
            self.assertEqual(requests.plan_request_retirement(
                lookup(refused["id"]), lookup(refusal_row["id"]), thread,
                self.referrers(refused["id"], store), refs_complete=True),
                (refused["id"], refusal_row["id"]))
            store.remove(refused["id"], "operator")
            request_tombstone = lookup(refused["id"])
            legacy_refs = self.referrers(refused["id"], store)
            with self.assertRaisesRegex(requests.ConversionError, "complete incoming-reference"):
                requests.plan_request_retirement(
                    request_tombstone, lookup(refusal_row["id"]), None,
                    legacy_refs, refs_complete=False)
            altered = {**legacy_refs[0], "body": {**legacy_refs[0]["body"], "outcome": "missing"}}
            with self.assertRaisesRegex(requests.ConversionError, "differs from the exact result"):
                requests.plan_request_retirement(
                    request_tombstone, lookup(refusal_row["id"]), None,
                    [altered], refs_complete=True)
            with self.assertRaisesRegex(requests.ConversionError, "successful work transition"):
                requests.plan_request_retirement(
                    request_tombstone, lookup(refusal_row["id"]), None,
                    [*legacy_refs, {"id": "e" * 32, "queue": "work",
                                    "refs": [refused["id"]]}], refs_complete=True)
            self.assertEqual(requests.plan_request_retirement(
                request_tombstone, lookup(refusal_row["id"]), None,
                legacy_refs, refs_complete=True), (refusal_row["id"],))
            store.remove(refusal_row["id"], "operator")
            self.assertEqual(self.thread(store), thread)
            self.assertEqual(lookup(request_id)["body"], successful["body"])
            self.assertEqual(lookup(success_row["id"])["body"], old_success)

    def test_a_recorded_refusal_cannot_be_retried_as_success(self):
        request = self.request(rev=3)
        _, refusal = requests.plan_open_request(request, self.thread(), result=None)
        self.assertEqual(refusal["body"]["outcome"], "stale")
        result = self.store.append(requests.RESULTS, actor=WORKER, **refusal)
        for row in (work_row("transition", 3, "blocked", 4, holder=WORKER),
                    work_row("wait", 3, "blocked", 5, body="{}")):
            self.store.append("work", row["body"], WORKER, id=row["id"], refs=row["refs"])
        thread = self.thread()
        self.assertEqual((thread["item"]["rev"], thread["item"]["status"]), (3, "blocked"))
        self.assertEqual(requests.plan_open_request(request, thread, result=result), (None, None))

    def test_reserved_reason_remains_verbatim(self):
        request = self.request()
        reason = work_view.WAIT_RESOLUTION_REASON
        evidence = {**request, "body": {**request["body"], "reason": reason}}
        transition, _ = requests.plan_open_request(evidence, self.thread(), result=None)
        row = {**transition, "seq": 4, "author": WORKER}
        view, = work_view.project([*self.rows, row], SCHEMA, message_lookup=lambda _: evidence)
        self.assertEqual((view["status"], view["reason"]), ("open", reason))
