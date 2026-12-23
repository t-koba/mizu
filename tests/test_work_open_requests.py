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
    from mizu_development import work_open_requests as requests
    from mizu_development import work_replay, work_view
    import migrate_work_open_results as migration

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
    def migrate(self, *args, **kwargs):
        """Run the migration with every queue it reads declared."""
        with support.work_config(extra=("work_open_requests", "work_open_results")):
            return migration.migrate(*args, **kwargs)

    def setUp(self):
        self.store = QueueStore(Path(self.enterContext(TemporaryDirectory())), parse_queues(QUEUES))
        self.lookup = partial(self.store.message, actor=WORKER)
        self.rows = [
            work_row("item", 1, "open", 1, origin=ORIGIN),
            work_row("transition", 2, "blocked", 2, holder=WORKER),
            work_row("wait", 2, "blocked", 3, body='{"kind":"unknown-extension"}'),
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
        self.assertEqual(result["body"], {"version": 2, "binding_state": "bound",
                                         "request": request["id"], "item": ITEM,
                                         "expected_rev": 2, "outcome": "opened",
                                         "observed_rev": 2, "transition": transition["id"]})
        self.assertEqual(result["refs"], [request["id"], transition["id"]])
        self.assertEqual(result["id"], requests.result_id(request["id"]))
        self.assertEqual(len({transition["id"], result["id"], request["id"]}), 3)
        stored = self.store.append("work", actor=WORKER, **transition)
        after = self.thread()
        self.assertEqual(after["item"], {**transition["body"], "origin": ORIGIN,
                                         "created_at": before["item"]["created_at"],
                                         "updated_at": stored["at"]})
        self.assertEqual(len(after["events"]), 4)

        # Interrupted after the transition; recover that result, even after later work.
        self.assertEqual(requests.plan_open_request(request, after, result=None), (None, result))
        self.store.append("work", {**CONTENT, "kind": "transition", "rev": 4,
                                   "status": "doing", **UNBOUND_DELIVERY,
                                   "holder": WORKER}, WORKER, refs=[transition["id"]])
        later = self.thread()
        self.assertEqual(requests.plan_open_request(request, later, result=None), (None, result))
        self.store.append(requests.RESULTS, actor=WORKER, **result)
        result_row = self.lookup(result["id"])
        for bad_body in (
                {key: value for key, value in result["body"].items()
                 if key != "expected_rev"},
                {**result["body"], "item": "wi_" + "e" * 32}):
            with self.subTest(result_body=bad_body), self.assertRaises(requests.ConversionError):
                requests.plan_open_request(
                    request, later, result={**result_row, "body": bad_body})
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
                work_replay.project([*self.rows, row], SCHEMA, message_lookup=lambda _: bad)
        for bad in ({**row, "refs": list(reversed(row["refs"]))},
                    {**row, "refs": [self.rows[1]["id"], request["id"]]},
                    {**row, "body": {**row["body"], "scope": "Changed"}},
                    {**row, "body": {**row["body"], "holder": WORKER}}):
            with self.subTest(event=bad), self.assertRaises(requests.ConversionError):
                work_replay.project([*self.rows, bad], SCHEMA, message_lookup=self.lookup)

    def test_only_trusted_worker_path_writes_results(self):
        request = self.request()
        blocked = self.thread()
        with self.assertRaises(Denied):
            self.store.append(requests.REQUESTS, request["body"], WORKER)
        with self.assertRaisesRegex(requests.ConversionError, "authenticated.*operator"):
            requests.plan_open_request({**request, "author": WORKER}, blocked, result=None)
        transition, result = requests.plan_open_request(request, blocked, result=None)
        with self.assertRaises(Denied):
            self.store.append_generic(requests.RESULTS, actor=WORKER, **result)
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
                          work_row("wait", 256, "blocked", 257, body='{"kind":"unknown-extension"}')])
        for outcome, rev, thread in (
                ("missing", None, None), ("stale", 2, blocked),
                ("nonblocked", 1, {"item": seed["body"], "events": [(seed, seed["body"])]}),
                ("exhausted", 256, {"item": work_replay.project(exhausted, SCHEMA)[0],
                                     "events": [(row, row["body"]) for row in exhausted]})):
            with self.subTest(outcome=outcome):
                transition, result = requests.plan_open_request(request, thread, result=None)
                self.assertIsNone(transition)
                self.assertEqual(result["body"], {"version": 2, "binding_state": "bound",
                                                  "request": request["id"], "item": ITEM,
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

    def legacy_result(self, request, *, bound=False, **changes):
        queues = deepcopy(QUEUES)
        for key in ("version", "binding_state", "source_id", "source_digest"):
            del queues[requests.RESULTS]["schema"][key]
        old = QueueStore(self.store.root, parse_queues(queues))
        transition, result = requests.plan_open_request(request, self.thread(), result=None)
        if transition:
            old.append("work", actor=WORKER, **transition)
        body = result["body"]
        del body["version"], body["binding_state"]
        if not bound:
            del body["item"], body["expected_rev"]
        return old.append(requests.RESULTS, dict(body, **changes), WORKER,
                          refs=result["refs"], id=migration.v1_id(request["id"]))

    def test_migrate_and_resume_request_retirement(self):
        success = self.request()
        first = self.legacy_result(success)
        refusal = self.request(3, "c" * 32)
        second = self.legacy_result(refusal, bound=True)
        retired = self.request(2, "d" * 32)
        third = self.legacy_result(retired)
        retired_bound = self.request(3, "e" * 32)
        fourth = self.legacy_result(retired_bound, bound=True)
        self.store.remove(retired["id"], "operator")
        self.store.remove(retired_bound["id"], "operator")
        thread = self.thread()
        for request, source in ((success, first), (refusal, second)):
            with self.assertRaises(requests.ConversionError):
                requests.plan_open_request(request, thread, result=dict(source, id=requests.result_id(request["id"])))
        self.assertFalse(self.migrate(self.store, limit=1))
        for operation in ("append", "remove"):
            original = getattr(self.store, operation)

            def interrupt(*args, **kwargs):
                original(*args, **kwargs)
                raise OSError("interrupted")

            with patch.object(self.store, operation, interrupt), self.assertRaisesRegex(OSError, "interrupted"):
                self.migrate(self.store)
        self.assertTrue(self.migrate(self.store))
        self.assertTrue(self.migrate(self.store))
        migrated = {}
        for request, source in ((success, first), (refusal, second),
                                (retired, third), (retired_bound, fourth)):
            receipt = self.lookup(requests.result_id(request["id"]))
            migrated[request["id"]] = receipt
            self.assertEqual(receipt["replaces"], source["id"])
            self.assertEqual(self.lookup(source["id"])["removed"]["by"], "operator")
            if request not in (retired, retired_bound):
                self.assertEqual(requests.plan_open_request(request, thread, result=receipt), (None, None))
        unavailable = migrated[retired["id"]]
        self.assertEqual(unavailable["body"]["binding_state"], "unavailable")
        self.assertFalse({"item", "expected_rev"} & unavailable["body"].keys())
        self.assertEqual(unavailable["refs"], [])
        bound = migrated[retired_bound["id"]]
        self.assertEqual(bound["body"]["binding_state"], "bound")
        self.assertEqual((bound["body"]["item"], bound["body"]["expected_rev"]), (ITEM, 3))
        self.assertEqual(bound["refs"], [])
        for request, receipt in ((retired, unavailable), (retired_bound, bound)):
            self.assertEqual(requests.plan_request_retirement(
                self.lookup(request["id"]), receipt, thread, self.referrers(request["id"]),
                refs_complete=True), (receipt["id"],))
            self.store.remove(receipt["id"], "operator")
        self.assertEqual(self.thread(), thread)

    def test_migration_preflight_before_any_result_write(self):
        first = self.legacy_result(self.request())
        self.legacy_result(self.request(1, "c" * 32), observed_rev=4)
        self.assertFalse(self.migrate(self.store, limit=1))
        with self.assertRaises(requests.ConversionError):
            self.migrate(self.store)
        self.assertEqual(self.lookup(first["id"]), first)
        self.assertEqual(self.store._head(requests.RESULTS), 2)

    def test_migration_preserves_external_reference_to_live_request(self):
        request = self.request()
        source = self.legacy_result(request)
        citation = self.store.append("questions", {"question": "Review this request"},
                                     WORKER, refs=[request["id"]])

        self.assertTrue(self.migrate(self.store))
        self.assertEqual(self.lookup(citation["id"]), citation)
        self.assertEqual(self.lookup(citation["id"])["refs"], [request["id"]])
        migrated = self.lookup(requests.result_id(request["id"]))
        self.assertEqual(migrated["body"]["request"], request["id"])
        self.assertEqual(self.lookup(source["id"])["removed"]["by"], "operator")

    def test_migration_requires_complete_refs_for_retired_request(self):
        request = self.request(rev=3, request_id="c" * 32)
        source = self.legacy_result(request, bound=True)
        citation = self.store.append("questions", {"question": "Review this request"},
                                     WORKER, refs=[request["id"]])
        self.store.remove(request["id"], "operator")

        with self.assertRaisesRegex(requests.ConversionError, "incomplete request references"):
            self.migrate(self.store)
        self.assertEqual(self.lookup(source["id"]), source)
        self.assertEqual(self.lookup(citation["id"]), citation)

    def test_migration_keeps_externally_referenced_source(self):
        source = self.legacy_result(self.request(1))
        self.store.append("questions", {"question": "Check this refusal"}, WORKER, refs=[source["id"]])
        with self.assertRaises(requests.ConversionError):
            self.migrate(self.store)
        self.assertEqual(self.lookup(source["id"]), source)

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
        reason = work_replay.WAIT_RESOLUTION_REASON
        evidence = {**request, "body": {**request["body"], "reason": reason}}
        transition, _ = requests.plan_open_request(evidence, self.thread(), result=None)
        row = {**transition, "seq": 4, "author": WORKER}
        view, = work_replay.project([*self.rows, row], SCHEMA, message_lookup=lambda _: evidence)
        self.assertEqual((view["status"], view["reason"]), ("open", reason))
