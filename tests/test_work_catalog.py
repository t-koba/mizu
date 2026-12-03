"""Exercise the advisory catalog against the real indexed queue, before cutover."""
import datetime as dt
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_work_view import ITEM_A, ITEM_B, QUEUES, SCHEMA, VIEW_SCRIPT, proof_fields, row

from mizu.errors import Denied
from mizu.kernel import parse_queues, queue_query as query_module
from mizu.kernel.queue_query import query_queue
from mizu.kernel.queues import QueueStore

with patch("sys.path", [str(VIEW_SCRIPT.parent), *sys.path]):
    import work_catalog as catalog
    from convert_work import inventory_id
    from work_lineage import edge_id


def event(kind, item, rev, seq, **fields):
    raw = row(kind, item, rev, seq, **fields)
    return {key: raw[key] for key in ("queue", "body", "id", "refs")}


class WorkCatalog(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.store = QueueStore(Path(root), parse_queues(QUEUES))
        self.reads = []
        self.catalog, self.seed = catalog.activation_writes(event("item", ITEM_A, 1, 1))

    def write(self, args, **options):
        return self.store.append(args["queue"], args["body"], "role:worker", id=args["id"],
                                 refs=args["refs"], **options)

    def query(self, args):
        self.reads.append((args["queue"], args["query"]["scope"], args.get("cursor")))
        return query_queue(self.store, args["queue"], "role:worker", query=args["query"],
                           cursor=args.get("cursor"))

    def project(self, **options):
        return catalog.project_catalog(self.query, SCHEMA, **options)

    def retire(self, item):
        receipt = catalog.retirement_write(self.query, SCHEMA, item)
        first = self.write(receipt)
        self.assertEqual(first["id"], receipt["id"])
        self.assertEqual(first["body"], receipt["body"])
        self.assertEqual(first["refs"], receipt["refs"])
        self.assertEqual(self.write(receipt), first)
        return receipt

    def plan_existing(self, item=ITEM_A, **options):
        return catalog.existing_candidate_write(self.query, SCHEMA, item, **options)

    def test_existing_open_and_doing_work_use_the_same_exact_candidate(self):
        self.write(self.seed)
        # An unrelated broken thread must not affect the per-item plan.
        self.write(event("transition", ITEM_B, 2, 8, refs=[self.seed["id"]]))
        request = self.plan_existing()
        self.assertEqual(request, self.catalog)
        self.assertEqual({(queue, scope["field"], scope["value"]) for queue, scope, _ in self.reads},
                         {(queue, "body.item", ITEM_A) for queue in ("work", catalog.QUEUE)})
        self.assertEqual(self.project(item=ITEM_A)["active"], [])  # planning did not write
        self.write(event("transition", ITEM_A, 2, 2, status="doing", holder="role:worker"))
        self.assertEqual(self.plan_existing(), request)
        first = self.write(request)
        retry = self.plan_existing()
        self.assertEqual(retry, request)
        self.assertEqual(self.write(retry), first)
        active, = self.project(item=ITEM_A)["active"]
        self.assertEqual((active["id"], active["view"]["status"]), (request["id"], "doing"))

    def test_existing_blocked_work_remains_discoverable(self):
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="blocked", holder="role:worker"))
        self.write(event("wait", ITEM_A, 2, 3, status="blocked", body='{"kind":"code_change"}'))
        request = self.plan_existing()
        self.assertEqual(request, self.catalog)
        self.write(request)
        self.assertEqual(self.project(item=ITEM_A)["active"][0]["view"]["status"], "blocked")

    def test_existing_planner_requires_an_active_replayable_thread(self):
        with self.assertRaisesRegex(catalog.ConversionError, "existing work thread"):
            self.plan_existing()
        self.write(self.catalog)  # a dangling candidate does not establish work
        with self.assertRaisesRegex(catalog.ConversionError, "existing work thread"):
            self.plan_existing()
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="done"))
        with self.assertRaisesRegex(catalog.ConversionError, "missing its immediate completion"):
            self.plan_existing()
        self.write(event("completion", ITEM_A, 2, 3, status="done", **proof_fields({})))
        with self.assertRaisesRegex(catalog.ConversionError, "closed work"):
            self.plan_existing()
        body = event("item", ITEM_B, 1, 4)["body"]
        self.store.append("work", body, "host", id=inventory_id(body, []))
        with self.assertRaisesRegex(catalog.ConversionError, "conversion inventory"):
            self.plan_existing(ITEM_B)

    def test_existing_planner_rejects_a_candidate_id_used_by_work(self):
        self.write(self.seed)
        doing = event("transition", ITEM_A, 2, 2, status="doing", holder="role:worker")
        self.write({**doing, "id": self.catalog["id"]})
        with self.assertRaisesRegex(catalog.ConversionError, "conflicts with a work event"):
            self.plan_existing()

    def test_existing_planner_rejects_an_unproven_tombstone(self):
        self.write(self.seed)
        self.write(self.catalog)
        self.store.remove(self.catalog["id"], "role:worker")
        with self.assertRaisesRegex(catalog.ConversionError, "retirement receipt is missing"):
            self.plan_existing()

    def test_item_lookup_rejects_a_tombstone_outside_its_index_scope(self):
        seed = event("item", ITEM_B, 1, 1)
        for request in catalog.activation_writes(seed):
            self.write(request)
        self.write(seed)
        self.write(event("transition", ITEM_B, 2, 2, status="done"))
        completion = self.write(event("completion", ITEM_B, 2, 3, status="done", **proof_fields({})))
        receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_B)
        self.write(receipt)
        self.store.remove(receipt["refs"][0], "role:worker")

        def wrong_scope(args):
            query = args["query"]
            if (args["queue"] == catalog.QUEUE
                    and query["scope"] == {"field": "body.item", "value": ITEM_A}):
                query = {**query, "scope": {"field": "body.item", "value": ITEM_B}}
            return query_queue(self.store, args["queue"], "role:worker", query=query,
                               cursor=args.get("cursor"))

        self.assertEqual(receipt["body"]["completion"], completion["id"])
        with self.assertRaisesRegex(catalog.ConversionError, "tombstone outside requested item"):
            catalog.project_catalog(wrong_scope, SCHEMA, item=ITEM_A)

    def test_activation_planning_rejects_malformed_or_unlinked_requests(self):
        for request in (None, {}, {"queue": "work", "body": None},
                        {"queue": "work", "id": "a" * 32, "body": {"kind": "item"}}):
            with self.subTest(request=request), self.assertRaises(catalog.ConversionError):
                catalog.activation_writes(request)
        malformed_seed = {**self.seed, "refs": ["b" * 32]}
        with self.assertRaisesRegex(catalog.ConversionError, "unreferenced revision-1 seed"):
            catalog.activation_writes(malformed_seed)
        inventory_body = {"kind": "item", "item": ITEM_A, "rev": 1,
                          "status": "open", "title": "Imported item"}
        inventory = {"queue": "work", "id": inventory_id(inventory_body, []),
                     "body": inventory_body, "refs": []}
        with self.assertRaisesRegex(catalog.ConversionError, "conversion inventory"):
            catalog.activation_writes(inventory)
        malformed_reopen = event("transition", ITEM_A, 2, 2, refs=[])
        with self.assertRaisesRegex(catalog.ConversionError, "referenced transition"):
            catalog.activation_writes(malformed_reopen, seed_event=self.seed["id"])
        colliding_reopen = event("transition", ITEM_A, 2, 2, refs=[self.seed["id"]])
        colliding_reopen["id"] = catalog.catalog_id(ITEM_A, self.seed["id"], 2)
        with self.assertRaisesRegex(catalog.ConversionError, "conflicts with its work event"):
            catalog.activation_writes(colliding_reopen, seed_event=self.seed["id"])

    def test_listing_pages_kind_index_and_replays_only_candidates(self):
        for write in catalog.activation_writes(event("item", ITEM_B, 1, 2)):
            self.write(write)
        self.write(self.catalog)
        self.write(self.seed)
        # An unrelated broken work thread is not read by the listing.
        self.write(event("transition", "wi_" + "c" * 32, 2, 3, refs=[self.seed["id"]]))
        result = self.project(limit=1)
        self.assertEqual([entry["item"] for entry in result["active"]], [ITEM_A, ITEM_B])
        self.assertEqual(result["stale"], [])
        catalog_reads = [(scope, cursor) for queue, scope, cursor in self.reads
                         if queue == "work_catalog"]
        self.assertGreaterEqual(len(catalog_reads), 2)
        self.assertTrue(all(scope == {"field": "body.kind", "value": "active"}
                            for scope, _ in catalog_reads))
        self.assertIsNone(catalog_reads[0][1])
        self.assertTrue(all(cursor for _, cursor in catalog_reads[1:]))
        self.assertEqual([(queue, scope) for queue, scope, _ in self.reads if queue != "work_catalog"],
                         [("work", {"field": "body.item", "value": item}) for item in (ITEM_A, ITEM_B)])
        self.reads.clear()
        self.assertEqual(self.project(item=ITEM_B)["active"], result["active"][1:])
        self.assertEqual(self.reads[0], ("work_catalog", {"field": "body.item", "value": ITEM_B}, None))

    def test_listing_enforces_a_total_page_budget(self):
        for write in catalog.activation_writes(event("item", ITEM_B, 1, 2)):
            self.write(write)
        self.write(self.catalog)
        self.write(self.seed)
        with self.assertRaisesRegex(catalog.ConversionError, "exceeds 1 pages"):
            self.project(limit=1, page_limit=1)
        catalog_reads = [entry for entry in self.reads if entry[0] == "work_catalog"]
        self.assertEqual(len(catalog_reads), 1)
        with self.assertRaisesRegex(catalog.ConversionError, "page limit must be"):
            self.project(page_limit=0)

    def test_partial_creation_survives_age_and_retries_exactly(self):
        first = self.write(self.catalog, now="2000-01-01T00:00:00+00:00")
        with self.assertRaisesRegex(catalog.ConversionError, "dangling catalog candidate"):
            self.project()
        with self.assertRaisesRegex(Denied, "different content"):
            self.write({**self.catalog, "body": {**self.catalog["body"], "seed_event": "f" * 32}})
        writes = catalog.activation_writes(self.seed)
        self.assertEqual(self.write(writes[0]), first)
        self.write(writes[1])
        for write in writes:
            self.write(write)
        result = self.project()
        self.assertEqual([(entry["id"], entry["seed_event"]) for entry in result["active"]],
                         [(first["id"], self.seed["id"])])

    def test_terminal_cleanup_and_reopen_use_distinct_catalog_generations(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="doing", holder="role:worker"))
        active, = self.project()["active"]
        self.assertEqual((active["id"], active["view"]["status"]), (self.catalog["id"], "doing"))
        self.write(event("transition", ITEM_A, 3, 3, status="done"))
        with self.assertRaisesRegex(catalog.ConversionError, "missing its immediate completion"):
            self.project(item=ITEM_A)
        completion = self.write(event("completion", ITEM_A, 3, 4, status="done", **proof_fields({})))
        closed = self.project(item=ITEM_A)
        self.assertEqual(closed["active"], [])
        stale, = closed["stale"]
        self.assertEqual(stale["id"], self.catalog["id"])
        with self.assertRaises(Denied):
            self.store.remove(stale["id"], "operator")
        receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_A)
        self.assertEqual(receipt["queue"], catalog.RETIREMENTS_QUEUE)
        self.assertEqual(receipt["refs"], [stale["id"], completion["id"]])
        self.assertEqual(receipt["body"], {"kind": "retirement", "item": ITEM_A, "seed_event": self.seed["id"], "candidate": stale["id"], "completion": completion["id"]})
        self.assertEqual(receipt["id"], catalog.retirement_id(ITEM_A, self.seed["id"], stale["id"], completion["id"]))
        stored = self.write(receipt)
        self.assertEqual(stored["id"], receipt["id"])
        self.assertEqual(stored["body"], receipt["body"])
        self.assertEqual(stored["refs"], receipt["refs"])
        self.assertEqual(self.write(receipt), stored)
        with self.assertRaisesRegex(Denied, "different content"):
            self.write({**receipt, "body": {**receipt["body"], "completion": "f" * 32}})
        self.store.remove(stale["id"], "role:worker")
        self.assertNotIn("body", self.write(self.catalog))  # old caller id is still reserved
        self.assertEqual(self.project(item=ITEM_A), {"active": [], "stale": []})
        self.assertEqual(self.project(), {"active": [], "stale": []})
        reopen = event("transition", ITEM_A, 4, 5, reason="Challenge completion")
        restore, transition = catalog.activation_writes(reopen, seed_event=self.seed["id"])
        self.assertNotEqual(restore["id"], stale["id"])
        self.assertEqual(restore["body"], self.catalog["body"])
        self.write(restore)
        with self.assertRaisesRegex(catalog.ConversionError, "incomplete catalog reopen"):
            self.project(item=ITEM_A)
        self.write(restore)
        self.write(transition)
        self.write(event("transition", ITEM_A, 5, 6, status="doing", holder="role:worker"))
        active, = self.project(item=ITEM_A)["active"]
        self.assertEqual((active["id"], active["view"]["rev"]), (restore["id"], 5))
        self.assertEqual([entry["id"] for entry in self.project()["active"]], [restore["id"]])

    def test_retirement_retries_reuse_receipt_after_terminal_correction(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="dropped", reason="Initially dropped"))
        dropped = self.write(event("completion", ITEM_A, 2, 3, status="dropped", reason="Initially dropped"))
        receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_A)
        self.assertEqual(receipt["body"]["completion"], dropped["id"])
        stored = self.write(receipt)
        self.write(event("transition", ITEM_A, 3, 4, status="done", reason="Corrected outcome"))
        self.write(event("completion", ITEM_A, 3, 5, status="done", **proof_fields({})))
        self.assertEqual(catalog.retirement_write(self.query, SCHEMA, ITEM_A), receipt)
        self.assertEqual(self.write(receipt), stored)
        self.store.remove(self.catalog["id"], "role:worker")
        self.assertEqual(self.project(item=ITEM_A), {"active": [], "stale": []})

    def test_removal_without_receipt_refuses(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="done"))
        self.write(event("completion", ITEM_A, 2, 3, status="done", **proof_fields({})))
        stale, = self.project(item=ITEM_A)["stale"]
        self.store.remove(stale["id"], "role:worker")
        with self.assertRaisesRegex(catalog.ConversionError, "retirement receipt is missing"):
            self.project(item=ITEM_A)
        with self.assertRaisesRegex(catalog.ConversionError, "retirement receipt is missing"):
            self.project()

    def test_valid_receipt_after_done_removal_is_ignored(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="doing", holder="role:worker"))
        self.write(event("transition", ITEM_A, 3, 3, status="done"))
        completion = self.write(event("completion", ITEM_A, 3, 4, status="done", **proof_fields({})))
        receipt = self.retire(ITEM_A)
        self.assertEqual(receipt["body"]["completion"], completion["id"])
        self.store.remove(self.catalog["id"], "role:worker")
        self.assertEqual(self.project(item=ITEM_A), {"active": [], "stale": []})
        self.assertEqual(self.project(), {"active": [], "stale": []})
        self.assertIn((catalog.RETIREMENTS_QUEUE, {"field": "body.candidate", "value": self.catalog["id"]}, None), self.reads)

    def test_first_listing_at_coupled_retirement_expiry(self):
        def day(number):
            return (dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
                    + dt.timedelta(days=number)).isoformat()

        # QUEUES and SCHEMA come from the shipped development declaration.
        for removal_day, first_expired in ((0, 32), (3, 33)):
            with self.subTest(removal_day=removal_day), tempfile.TemporaryDirectory() as root:
                self.store = QueueStore(Path(root), parse_queues(QUEUES))
                with patch.object(query_module, "now", return_value=day(0)) as clock:
                    # A surviving entry forces the first listing to page past
                    # the newer tombstone before proof lookups can mutate it.
                    for request in catalog.activation_writes(event("item", ITEM_B, 1, 4)):
                        self.write(request, now=day(0))
                    self.write(self.catalog, now=day(0))
                    self.write(self.seed, now=day(0))
                    self.write(event("transition", ITEM_A, 2, 2, status="done"), now=day(0))
                    self.write(event("completion", ITEM_A, 2, 3, status="done", **proof_fields({})),
                               now=day(0))
                    receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_A)
                    proof = self.write(receipt, now=day(0))
                    candidate_id = self.catalog["id"]
                    removal = self.store.remove(candidate_id, "role:worker", now=day(removal_day))
                    if removal_day:
                        clock.return_value = day(32)
                        self.assertEqual(self.project(item=ITEM_A), {"active": [], "stale": []})
                        self.assertEqual(self.store._message(catalog.RETIREMENTS_QUEUE, proof["seq"])["id"],
                                         proof["id"])
                        self.assertIsNotNone(self.store._removed(catalog.QUEUE, removal["seq"]))

                    clock.return_value = day(first_expired)
                    self.reads.clear()
                    result = self.project(limit=1)
                    self.assertEqual([entry["item"] for entry in result["active"]], [ITEM_B])
                    self.assertEqual(result["stale"], [])
                    fresh_queries = [queue for queue, _, cursor in self.reads if cursor is None]
                    self.assertEqual(fresh_queries, [catalog.QUEUE, catalog.RETIREMENTS_QUEUE,
                                                     catalog.QUEUE, "work"])
                    # Observe without another retention pass on either queue.
                    self.assertIsNone(self.store._message(catalog.RETIREMENTS_QUEUE, proof["seq"]))
                    self.assertIsNone(self.store._removed(catalog.QUEUE, removal["seq"]))
                    self.assertIsNone(self.store._id_pointer(candidate_id))
                    dead_name = f"{removal['seq']:020d}.json"
                    for phase in (0, 1):
                        self.assertFalse((self.store.root / "queues" / catalog.QUEUE
                                          / f"dead-{phase}" / dead_name).exists())

    def test_malformed_and_duplicate_receipts_refuse(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="done"))
        self.write(event("completion", ITEM_A, 2, 3, status="done", **proof_fields({})))
        receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_A)
        self.write(receipt)
        self.store.remove(self.catalog["id"], "role:worker")
        self.assertEqual(self.project(item=ITEM_A), {"active": [], "stale": []})
        cases = [
            ("pin the exact candidate", lambda row: {**row, "message": {**row["message"], "refs": []}}),
            ("requires an exact body", lambda row: {**row, "message": None}),
            ("unauthorized", lambda row: {**row, "author": "host"}),
            ("outside requested candidate", lambda row: {**row, "message": {**row["message"], "body": {**row["message"]["body"], "candidate": "f" * 32}}}),
            ("pin the exact candidate", lambda row: {**row, "message": {**row["message"], "refs": [receipt["body"]["candidate"], "f" * 32]}}),
            ("does not match", lambda row: {**row, "id": "f" * 32}),
        ]
        for error, mutate in cases:
            with self.subTest(error=error):
                def corrupted(args, _mutate=mutate):
                    page = self.query(args)
                    if args["queue"] == catalog.RETIREMENTS_QUEUE and page["rows"]:
                        page["rows"] = [_mutate(dict(page["rows"][0]))]
                    return page
                with self.assertRaisesRegex(catalog.ConversionError, error):
                    catalog.project_catalog(corrupted, SCHEMA, item=ITEM_A)
        def removed_receipt(args):
            page = self.query(args)
            if args["queue"] == catalog.RETIREMENTS_QUEUE and page["rows"]:
                row = dict(page["rows"][0])
                row.update(removed=True, author=None, message=None, removed_by="role:worker", removed_at="2035-01-01T00:00:00+00:00")
                page["rows"] = [row]
            return page
        with self.assertRaisesRegex(catalog.ConversionError, "removed"):
            catalog.project_catalog(removed_receipt, SCHEMA, item=ITEM_A)
        # Duplicate receipts are written before removal, when the candidate is still live.
        for write in catalog.activation_writes(event("item", ITEM_B, 1, 9)):
            self.write(write)
        self.write(event("transition", ITEM_B, 2, 10, status="done"))
        self.write(event("completion", ITEM_B, 2, 11, status="done", **proof_fields({})))
        second_receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_B)
        self.write(second_receipt)
        duplicate_body = {"kind": "retirement", "item": ITEM_B, "seed_event": second_receipt["body"]["seed_event"], "candidate": second_receipt["body"]["candidate"], "completion": second_receipt["body"]["seed_event"]}
        duplicate = {"queue": catalog.RETIREMENTS_QUEUE, "id": catalog.retirement_id(ITEM_B, duplicate_body["seed_event"], duplicate_body["candidate"], duplicate_body["completion"]), "refs": [duplicate_body["candidate"], duplicate_body["completion"]], "body": duplicate_body}
        self.write(duplicate)
        self.store.remove(second_receipt["body"]["candidate"], "role:worker")
        with self.assertRaisesRegex(catalog.ConversionError, "duplicate retirement receipt"):
            self.project(item=ITEM_B)

    def test_active_item_cannot_be_retired(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="doing", holder="role:worker"))
        with self.assertRaisesRegex(catalog.ConversionError, "active item cannot be retired"):
            catalog.retirement_write(self.query, SCHEMA, ITEM_A)
        fake_completion = self.seed["id"]
        body = {"kind": "retirement", "item": ITEM_A, "seed_event": self.seed["id"], "candidate": self.catalog["id"], "completion": fake_completion}
        receipt = {"queue": catalog.RETIREMENTS_QUEUE, "id": catalog.retirement_id(ITEM_A, self.seed["id"], self.catalog["id"], fake_completion), "refs": [self.catalog["id"], fake_completion], "body": body}
        self.write(receipt)
        self.store.remove(self.catalog["id"], "role:worker")
        with self.assertRaisesRegex(catalog.ConversionError, "retirement completion"):
            self.project(item=ITEM_A)

    def test_reopened_item_remains_discoverable_with_historical_receipt(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="done"))
        first_completion = self.write(event("completion", ITEM_A, 2, 3, status="done", **proof_fields({})))
        first_receipt = self.retire(ITEM_A)
        self.assertEqual(first_receipt["body"]["completion"], first_completion["id"])
        self.store.remove(self.catalog["id"], "role:worker")
        self.assertEqual(self.project(item=ITEM_A), {"active": [], "stale": []})
        reopen = event("transition", ITEM_A, 3, 4, reason="Challenge completion")
        restore, transition = catalog.activation_writes(reopen, seed_event=self.seed["id"])
        self.assertNotEqual(restore["id"], self.catalog["id"])
        self.write(transition)
        self.write(event("transition", ITEM_A, 4, 5, status="doing", holder="role:worker"))
        self.assertEqual(self.plan_existing(), restore)
        self.write(restore)
        self.assertEqual(self.plan_existing(limit=1), restore)
        active, = self.project(item=ITEM_A)["active"]
        self.assertEqual(active["id"], restore["id"])
        listed = self.project()["active"]
        self.assertEqual([entry["id"] for entry in listed], [restore["id"]])

    def test_continued_retires_only_with_exact_outgoing_edge(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="continued"))
        self.write(event("completion", ITEM_A, 2, 3, status="continued"))
        with self.assertRaisesRegex(catalog.ConversionError, "no outgoing edge"):
            catalog.retirement_write(self.query, SCHEMA, ITEM_A)
        target = self.write(event("item", ITEM_B, 1, 4))
        edge = {"kind": "continuation", "source_item": ITEM_A, "source_event": "00000000000000000000000000000002", "source_rev": 2, "target_item": ITEM_B, "target_event": target["id"], "target_rev": 1}
        self.write({"queue": "work_lineage", "body": edge, "id": edge_id(ITEM_A, edge["source_event"], ITEM_B), "refs": [edge["source_event"], target["id"]]})
        receipt = self.retire(ITEM_A)
        self.store.remove(self.catalog["id"], "role:worker")
        self.assertEqual(self.project(item=ITEM_A), {"active": [], "stale": []})
        self.assertEqual(self.project(), {"active": [], "stale": []})

    def test_duplicate_candidates_across_pages_are_rejected(self):
        self.write({**self.catalog, "id": catalog.catalog_id(ITEM_A, self.seed["id"], 3)})
        self.write(self.catalog)
        self.write(self.seed)
        with self.assertRaisesRegex(catalog.ConversionError, "duplicate catalog candidate"):
            catalog.project_catalog(self.query, SCHEMA, limit=1)
        with self.assertRaisesRegex(catalog.ConversionError, "exceeds 1 pages"):
            self.plan_existing(limit=1, page_limit=1)
        with self.assertRaisesRegex(catalog.ConversionError, "duplicate catalog candidate"):
            self.plan_existing(limit=1)

    def test_corrupt_rows_fail_closed(self):
        self.write(self.catalog)
        self.write(self.seed)

        def corrupt(**changes):
            def query(args):
                page = self.query(args)
                if args["queue"] == "work_catalog":
                    page["rows"] = [{**page["rows"][0], **changes}]
                return page
            return query

        for changes, error in (
                ({"author": "host"}, "unauthorized"), ({"message": None}, "exact body"),
                ({"message": {"body": self.catalog["body"], "refs": [self.seed["id"]]}}, "empty refs"),
                ({"id": "f" * 32}, "id does not match"),
                ({"message": {"body": {**self.catalog["body"], "seed_event": "f" * 32}, "refs": []}},
                 "seed does not match")):
            with self.subTest(changes=changes), self.assertRaisesRegex(catalog.ConversionError, error):
                catalog.project_catalog(corrupt(**changes), SCHEMA)
        self.store.remove(self.seed["id"], "operator")
        with self.assertRaisesRegex(catalog.ConversionError, "removed, null"):
            self.project()
        self.store.remove(self.catalog["id"], "role:worker")
        with self.assertRaisesRegex(catalog.ConversionError, "retirement receipt is missing"):
            self.project()

        for changes in ({"removed_by": "host"}, {"deliver_at": "2035-01-01T00:00:00+00:00"}):
            def unauthorized_removal(args):
                page = self.query(args)
                if args["queue"] == "work_catalog":
                    page["rows"][0].update(changes)
                return page

            with self.subTest(changes=changes), self.assertRaisesRegex(
                    catalog.ConversionError, "authorized worker removal"):
                catalog.project_catalog(unauthorized_removal, SCHEMA)
