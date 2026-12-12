"""Exercise the advisory catalog against the real indexed queue, before cutover."""
import base64
import datetime as dt
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_work_view import ITEM_A, ITEM_B, QUEUES, SCHEMA, VIEW_SCRIPT, proof_fields, row

from mizu.errors import Denied
from mizu.kernel import parse_queues, queue_query as query_module
from mizu.kernel.queue_query import (
    MAX_BYTES as QUERY_MAX_BYTES, MAX_ROWS as QUERY_MAX_ROWS, query_queue,
)
from mizu.kernel.queues import QueueStore

with patch("sys.path", [str(VIEW_SCRIPT.parent), *sys.path]):
    import work_catalog as catalog
    import work_ready
    import work_wait_results
    from convert_work import DIGEST, canonical, inventory_id
    from work_lineage import edge_id


def event(kind, item, rev, seq, **fields):
    raw = row(kind, item, rev, seq, **fields)
    return {key: raw[key] for key in ("queue", "body", "id", "refs")}


EMPTY = {"active": [], "stale": [], "incomplete": [], "coverage_incomplete": False,
         "item_filter": None}


def empty_for(item=None):
    return {**EMPTY, "item_filter": item}


def _flatten(writes):
    chunks, candidate, work = writes
    return (*chunks, candidate, work)


def _write_all(test, writes):
    for request in _flatten(writes):
        test.write(request)


class SharedDigestValidator(unittest.TestCase):
    def test_work_helpers_reuse_conversion_digest_format(self):
        self.assertIs(catalog._DIGEST_RE, DIGEST)
        self.assertIs(work_ready._DIGEST, DIGEST)
        self.assertIs(work_wait_results._DIGEST, DIGEST)
        for value in ("0" * 64, "f" * 64):
            self.assertIsNotNone(DIGEST.fullmatch(value))
        for value in ("0" * 63, "0" * 65, "0" * 64 + "!", "0" * 64 + "\n"):
            self.assertIsNone(DIGEST.fullmatch(value))


class WorkCatalog(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.store = QueueStore(Path(root), parse_queues(QUEUES))
        self.reads = []
        self.chunks, self.catalog, self.seed = self.plan(event("item", ITEM_A, 1, 1), SCHEMA)
        self.reads.clear()

    def plan(self, work, schema=SCHEMA, **options):
        return catalog.activation_writes(self.query, work, schema, message_lookup=self.message, **options)

    def message(self, identifier):
        try:
            return self.store.message(identifier, "role:worker")
        except Denied as exc:
            if exc.args != (f"No message {identifier}",):
                raise
            return None

    def write(self, args, **options):
        return self.store.append(args["queue"], args["body"], "role:worker", id=args["id"],
                                 refs=args["refs"], **options)

    def query(self, args):
        self.reads.append((args["queue"], args["query"]["scope"], args.get("cursor")))
        return query_queue(self.store, args["queue"], "role:worker", query=args["query"],
                           cursor=args.get("cursor"))

    def project(self, **options):
        options.setdefault("message_lookup", self.message)
        return catalog.project_catalog(self.query, SCHEMA, **options)

    def retire(self, item):
        receipt = catalog.retirement_write(self.query, SCHEMA, item, message_lookup=self.message)
        first = self.write(receipt)
        self.assertEqual(first["id"], receipt["id"])
        self.assertEqual(first["body"], receipt["body"])
        self.assertEqual(first["refs"], receipt["refs"])
        self.assertEqual(self.write(receipt), first)
        return receipt

    def plan_existing(self, item=ITEM_A, **options):
        return catalog.existing_candidate_write(self.query, SCHEMA, item, **options)

    def test_existing_open_and_doing_work_use_the_same_exact_candidate(self):
        created = "2025-01-01T00:00:00+00:00"
        seed = self.write(self.seed, now=created)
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
        self.assertEqual(active["view"]["created_at"], seed["at"])
        self.assertNotIn("created_at", seed["body"])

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
        _, candidate, seed = self.plan(seed, SCHEMA)
        self.write(candidate)
        self.assertEqual(self.write(seed), self.write(seed))
        self.write(event("transition", ITEM_B, 2, 2, status="done"))
        completion = self.write(event("completion", ITEM_B, 2, 3, status="done", **proof_fields({})))
        receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_B, message_lookup=self.message)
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
            catalog.project_catalog(wrong_scope, SCHEMA, item=ITEM_A, message_lookup=self.message)

    def test_activation_planning_rejects_malformed_or_unlinked_requests(self):
        for request in (None, {}, {"queue": "work", "body": None},
                        {"queue": "work", "id": "a" * 32, "body": {"kind": "item"}}):
            with self.subTest(request=request), self.assertRaises(catalog.ConversionError):
                self.plan(request, SCHEMA)
        malformed_seed = {**self.seed, "refs": ["b" * 32]}
        with self.assertRaisesRegex(catalog.ConversionError, "unreferenced revision-1 seed"):
            self.plan(malformed_seed, SCHEMA)
        inventory_body = {"kind": "item", "item": ITEM_A, "rev": 1,
                          "status": "open", "title": "Imported item"}
        inventory = {"queue": "work", "id": inventory_id(inventory_body, []),
                     "body": inventory_body, "refs": []}
        with self.assertRaisesRegex(catalog.ConversionError, "conversion inventory"):
            self.plan(inventory, SCHEMA)
        malformed_reopen = event("transition", ITEM_A, 2, 2, refs=[])
        with self.assertRaisesRegex(catalog.ConversionError, "referenced transition"):
            self.plan(malformed_reopen, SCHEMA, seed_event=self.seed["id"])
        colliding_reopen = event("transition", ITEM_A, 2, 2, refs=[self.seed["id"]], reason="Challenge")
        colliding_reopen["id"] = catalog.catalog_id(ITEM_A, self.seed["id"], 2)
        with self.assertRaisesRegex(catalog.ConversionError, "conflicts with its work event"):
            self.plan(colliding_reopen, SCHEMA, seed_event=self.seed["id"])

    def test_listing_pages_kind_index_and_replays_only_candidates(self):
        for write in _flatten(self.plan(event("item", ITEM_B, 1, 2), SCHEMA)):
            self.write(write)
        self.write(self.catalog)
        self.write(self.seed)
        # An unrelated broken work thread is not read by the listing.
        self.write(event("transition", "wi_" + "c" * 32, 2, 3, refs=[self.seed["id"]]))
        self.reads.clear()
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
        self.assertEqual([(queue, scope) for queue, scope, _ in self.reads
                          if queue not in (catalog.QUEUE, catalog.ACTIVATIONS_QUEUE, catalog.ABORTS_QUEUE)],
                         [("work", {"field": "body.item", "value": item}) for item in (ITEM_A, ITEM_B)])
        self.assertTrue(any(queue == catalog.ACTIVATIONS_QUEUE
                            and scope == {"field": "body.kind", "value": "activation"}
                            for queue, scope, _ in self.reads))
        self.reads.clear()
        self.assertEqual(self.project(item=ITEM_B)["active"], result["active"][1:])
        self.assertEqual(self.reads[0], ("work_catalog", {"field": "body.item", "value": ITEM_B}, None))

    def test_listing_enforces_a_total_page_budget(self):
        for write in _flatten(self.plan(event("item", ITEM_B, 1, 2), SCHEMA)):
            self.write(write)
        self.write(self.catalog)
        self.write(self.seed)
        with self.assertRaisesRegex(catalog.ConversionError, "exceeds 1 pages"):
            self.project(limit=1, page_limit=1)
        catalog_reads = [entry for entry in self.reads if entry[0] == "work_catalog"]
        self.assertEqual(len(catalog_reads), 1)
        with self.assertRaisesRegex(catalog.ConversionError, "page limit must be"):
            self.project(page_limit=0)

    def recover(self, item, **options):
        options.setdefault("message_lookup", self.message)
        return catalog.recover_activation(self.query, SCHEMA, item, **options)

    def test_partial_creation_survives_age_and_recovers_without_event_context(self):
        self.write(self.catalog)
        self.write(self.seed)

        def interrupt():
            work = event("item", ITEM_B, 1, 2, body="Unicode \N{SNOWMAN} and JSON escaping \n")
            chunks, candidate, work = self.plan(work, SCHEMA)
            old = "2000-01-01T00:00:00+00:00"
            chunk_ids = [self.write(chunk, now=old)["id"] for chunk in chunks]
            return (chunk_ids, self.write(candidate, now=old)["id"],
                    hashlib.sha256(canonical(work)).digest())

        chunk_ids, candidate_id, exact_digest = interrupt()
        intent_id = chunk_ids[0]
        result = self.project()
        self.assertEqual([entry["item"] for entry in result["active"]], [ITEM_A])
        self.assertEqual(result["stale"], [])
        self.assertTrue(result["coverage_incomplete"])
        gap, = result["incomplete"]
        self.assertEqual((gap["item"], gap["id"], gap["reason"], gap["recoverable"]),
                         (ITEM_B, candidate_id, "missing_work", True))
        plan = self.recover(ITEM_B)
        self.assertIsNone(plan["remove"])
        *plan_chunks, candidate, work = plan["writes"]
        self.assertEqual(([chunk["id"] for chunk in plan_chunks], candidate["id"]), (chunk_ids, candidate_id))
        self.assertEqual(hashlib.sha256(canonical(work)).digest(), exact_digest)
        with self.assertRaisesRegex(Denied, "different content"):
            self.write({**candidate, "body": {**candidate["body"], "seed_event": "f" * 32}})
        with self.assertRaisesRegex(Denied, "different content"):
            changed = {**work, "body": {**work["body"], "title": "Changed"}}
            changed_chunks, _, _ = catalog._activation_writes(changed, SCHEMA)
            self.write(changed_chunks[0])
        written = [self.write(request) for request in plan["writes"]]
        verified = self.recover(ITEM_B)
        self.assertEqual(verified["remove"], [{"id": chunk_id} for chunk_id in chunk_ids])
        self.assertEqual(verified["writes"], ())
        self.assertEqual([self.write(request) for request in verified["writes"]], [])
        for removal in verified["remove"]:
            self.store.remove(removal["id"], "role:worker")
        self.assertIsNone(self.recover(ITEM_B))
        with self.assertRaisesRegex(Denied, "removed and cannot be reused while reserved"):
            self.write(plan_chunks[0])
        result = self.project()
        self.assertFalse(result["coverage_incomplete"])
        self.assertEqual(result["incomplete"], [])
        self.assertEqual({entry["item"] for entry in result["active"]}, {ITEM_A, ITEM_B})

    def test_intent_only_and_candidate_only_are_both_incomplete(self):
        self.write(self.catalog)
        chunks, candidate, work = self.plan(event("item", ITEM_B, 1, 2), SCHEMA)
        for chunk in chunks:
            self.write(chunk)
        result = self.project()
        self.assertEqual(result["active"], [])
        self.assertTrue(result["coverage_incomplete"])
        self.assertEqual({entry["item"]: (entry["reason"], entry["recoverable"])
                          for entry in result["incomplete"]},
                         {ITEM_A: ("missing_work", False), ITEM_B: ("missing_candidate", True)})
        self.assertIsNone(self.recover(ITEM_A))
        plan = self.recover(ITEM_B)
        self.assertIsNone(plan["remove"])
        *plan_chunks, plan_candidate, plan_work = plan["writes"]
        self.assertEqual((plan_candidate["id"], plan_work["id"]), (candidate["id"], work["id"]))
        self.assertEqual([chunk["id"] for chunk in plan_chunks], [chunk["id"] for chunk in chunks])
        for request in plan["writes"]:
            self.write(request)
        recovered = self.recover(ITEM_B)
        self.assertEqual(recovered["writes"], ())
        self.assertEqual(recovered["remove"], [{"id": chunk["id"]} for chunk in chunks])
        self.assertFalse(self.project(item=ITEM_B)["coverage_incomplete"])

    def test_conflicting_or_malformed_intent_fails_closed(self):
        self.write(self.catalog)
        for chunk in self.chunks:
            self.write(chunk)

        # Global discovery checks only small metadata, never payload.
        for changes, error in (({"candidate": "f" * 32}, "does not match"),
                               ({"part": 7}, "part outside its count"),):
            def corrupt_meta(args, _changes=changes):
                page = self.query(args)
                if args["queue"] == catalog.ACTIVATIONS_QUEUE and page["rows"]:
                    row = page["rows"][0]
                    # Metadata rows carry body.* fields without message/chunk.
                    if "message" in row and isinstance(row.get("message"), dict):
                        row["message"]["body"].update(_changes)
                    else:
                        for key, value in _changes.items():
                            row[f"body.{key}"] = value
                return page

            with self.subTest(error=error), self.assertRaisesRegex(catalog.ConversionError, error):
                catalog.project_catalog(corrupt_meta, SCHEMA, message_lookup=self.message)
        # Payload validation happens only in the single-item recovery helper.
        undeclared = {**self.seed, "body": {**self.seed["body"], "unknown": "field"}}
        with self.assertRaisesRegex(catalog.ConversionError, "undeclared work fields"):
            self.plan(undeclared, SCHEMA)
        raw = canonical(undeclared)
        invalid_schema = base64.b64encode(raw).decode("ascii")
        invalid_digest = hashlib.sha256(raw).hexdigest()
        for changes, error in (({"chunk": "!!!!"}, "encoding"),
                               ({"chunk": invalid_schema, "digest": invalid_digest}, "undeclared work fields"),
                               ({"candidate": "f" * 32}, "does not match"),
                               ({"chunk": "A" * (catalog.CHUNK_CHARS + 4)}, "size bound")):
            def corrupt_payload(args, _changes=changes):
                page = self.query(args)
                if args["queue"] == catalog.ACTIVATIONS_QUEUE and page["rows"]:
                    for row in page["rows"]:
                        if "message" in row and isinstance(row.get("message"), dict):
                            row["message"]["body"].update(_changes)
                return page

            with self.subTest(error=error), self.assertRaisesRegex(catalog.ConversionError, error):
                catalog.recover_activation(corrupt_payload, SCHEMA, ITEM_A, message_lookup=self.message)
        self.write({**self.seed, "body": {**self.seed["body"], "title": "Conflicting work"}})
        with self.assertRaisesRegex(catalog.ConversionError, "conflicts with its exact intent"):
            self.recover(ITEM_A)
        other_chunks, _, _ = catalog._activation_writes(event("item", ITEM_A, 1, 9), SCHEMA)
        for chunk in other_chunks:
            self.write(chunk)
        with self.assertRaisesRegex(catalog.ConversionError, "conflicting catalog activation intents"):
            self.project(limit=1)

    def test_two_intents_cannot_claim_the_same_work_id(self):
        for chunk in self.chunks:
            self.write(chunk)
        conflicting_chunks, _, _ = self.plan(event("item", ITEM_B, 1, 1), SCHEMA)
        for chunk in conflicting_chunks:
            self.write(chunk)
        with self.assertRaisesRegex(catalog.ConversionError, "conflicting request ids"):
            self.project()

    def test_recovery_rejects_conflicting_live_candidate(self):
        work = event("item", ITEM_A, 1, 1)
        chunks, candidate, _ = self.plan(work, SCHEMA)
        for request in chunks:
            self.write(request)
        conflicting = catalog._candidate_write(ITEM_A, "a" * 32, 1)
        self.write(conflicting)
        with self.assertRaisesRegex(catalog.ConversionError, "conflicts with the live catalog candidate"):
            self.recover(ITEM_A)

    def test_recovery_fails_closed_on_unproved_retired_candidate(self):
        work = event("item", ITEM_A, 1, 1)
        chunks, candidate, _ = self.plan(work, SCHEMA)
        for request in chunks:
            self.write(request)
        self.write(candidate)
        self.store.remove(candidate["id"], "role:worker")
        with self.assertRaisesRegex(catalog.ConversionError, "retirement receipt is missing"):
            self.recover(ITEM_A)

    def test_activation_request_ids_cannot_overlap_between_items(self):
        first = event("item", ITEM_A, 1, 1)
        first_chunks, first_candidate, _ = self.plan(first, SCHEMA)
        second = event("item", ITEM_B, 1, 2)
        second["id"] = first_candidate["id"]
        second_chunks, _, _ = self.plan(second, SCHEMA)
        for request in (*first_chunks, *second_chunks):
            self.write(request)
        with self.assertRaisesRegex(catalog.ConversionError, "conflicting request ids"):
            self.project()

    def test_large_schema_valid_intent_fits_bounded_chunk_queries(self):
        # Maximize the work schema's large text/list fields to exercise chunking.
        face = "\N{GRINNING FACE}"
        work = event("item", ITEM_A, 1, 1, body=face * 32768, scope=face * 4000,
                     reason=face * 16384, title=face * 200, checks=[face * 256] * 64,
                     origin=canonical("x" * 512).decode("utf-8"))
        chunks, candidate, work = self.plan(work, SCHEMA)
        raw = canonical(work)
        encoded_len = len(base64.b64encode(raw))
        self.assertGreater(encoded_len, 245760)
        self.assertLessEqual(len(raw), catalog.MAX_REQUEST_BYTES)
        self.assertGreater(len(chunks), 1)
        self.assertLessEqual(len(chunks), catalog.MAX_PARTS)
        for chunk in chunks:
            self.assertLessEqual(len(chunk["body"]["chunk"]), catalog.CHUNK_CHARS)
            self.assertEqual(len(chunk["body"]["chunk"]) % 4, 0)
            self.assertEqual(chunk["id"], catalog.activation_chunk_id(candidate["id"], work["id"], chunk["body"]["part"]))
            self.write(chunk)
        # Each exact chunk with its message fits one bounded query page.
        selected = ["seq", "queue", "id", "author", "removed", "removed_by",
                    "removed_at", "deliver_at", "replaces", "replaced_by", "message"]
        for chunk in chunks:
            page = self.query({"queue": catalog.ACTIVATIONS_QUEUE,
                               "query": {"scope": {"field": "body.candidate", "value": candidate["id"]},
                                         "where": {"op": "eq", "field": "id", "value": chunk["id"]},
                                         "select": selected, "limit": 1}})
            self.assertEqual([row["id"] for row in page["rows"]], [chunk["id"]])
            self.assertLessEqual(len(json.dumps(page).encode("utf-8")), QUERY_MAX_BYTES)
        plan = self.recover(ITEM_A)
        self.assertIsNone(plan["remove"])
        *plan_chunks, plan_candidate, plan_work = plan["writes"]
        self.assertEqual([c["id"] for c in plan_chunks], [c["id"] for c in chunks])
        self.assertEqual(plan_candidate["id"], candidate["id"])
        self.assertEqual(plan_work, work)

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
        receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_A, message_lookup=self.message)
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
        self.assertEqual(self.project(item=ITEM_A), empty_for(ITEM_A))
        self.assertEqual(self.project(), EMPTY)
        reopen = event("transition", ITEM_A, 4, 5, reason="Challenge completion")
        chunks, restore, transition = self.plan(reopen, SCHEMA, seed_event=self.seed["id"])
        self.assertNotEqual(restore["id"], stale["id"])
        self.assertEqual(restore["body"], self.catalog["body"])
        for chunk in chunks:
            self.write(chunk)
        self.write(restore)
        del reopen, transition
        pending = self.project(item=ITEM_A)
        self.assertEqual(pending["active"], [])
        self.assertTrue(pending["coverage_incomplete"])
        self.assertTrue(pending["incomplete"][0]["recoverable"])
        plan = self.recover(ITEM_A)
        self.assertIsNone(plan["remove"])
        for request in plan["writes"]:
            self.write(request)
        recovered = self.recover(ITEM_A)
        self.assertEqual(recovered["writes"], ())
        self.assertEqual(recovered["remove"], [{"id": chunk["id"]} for chunk in chunks])
        self.write(event("transition", ITEM_A, 5, 6, status="doing", holder="role:worker"))
        active, = self.project(item=ITEM_A)["active"]
        self.assertEqual((active["id"], active["view"]["rev"]), (restore["id"], 5))
        self.assertEqual([entry["id"] for entry in self.project()["active"]], [restore["id"]])

    def test_retirement_requires_replay_evidence_for_inline_terminal(self):
        seed = row("item", ITEM_A, 1, 1, author="role:worker")
        candidate = catalog.catalog_id(ITEM_A, seed["id"])
        cases = [
            ("done", "role:worker", {}, False),
            ("dropped", "host", {}, False),
            ("dropped", "role:worker", {}, True),
            ("done", "role:worker", proof_fields({}), True),
            ("done", "role:worker",
             {**proof_fields({}), "reason": catalog.WAIT_RESOLUTION_REASON}, False),
        ]
        for status, author, fields, accepted in cases:
            with self.subTest(status=status, author=author, fields=fields):
                tail = row("transition", ITEM_A, 2, 2, author=author,
                           status=status, **fields)
                thread = {"item": {"item": ITEM_A},
                          "events": [(seed, seed["body"]), (tail, tail["body"])]}
                receipt = {"candidate": candidate, "item": ITEM_A,
                           "seed_event": seed["id"], "completion": tail["id"]}
                if accepted:
                    catalog._validate_retirement(candidate, receipt, thread)
                else:
                    with self.assertRaisesRegex(
                            catalog.ConversionError,
                            "retirement completion does not match"):
                        catalog._validate_retirement(candidate, receipt, thread)

    def test_retirement_retries_reuse_receipt_after_terminal_correction(self):
        self.write(self.catalog)
        self.write(self.seed)
        dropped = self.write(event("transition", ITEM_A, 2, 2, status="dropped",
                                   reason="Initially dropped"))
        receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_A, message_lookup=self.message)
        self.assertEqual(receipt["body"]["completion"], dropped["id"])
        stored = self.write(receipt)
        self.write(event("transition", ITEM_A, 3, 3, status="done", reason="Corrected outcome"))
        self.write(event("completion", ITEM_A, 3, 4, status="done", **proof_fields({})))
        self.assertEqual(catalog.retirement_write(self.query, SCHEMA, ITEM_A, message_lookup=self.message), receipt)
        self.assertEqual(self.write(receipt), stored)
        self.store.remove(self.catalog["id"], "role:worker")
        self.assertEqual(self.project(item=ITEM_A), empty_for(ITEM_A))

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
        self.assertEqual(self.project(item=ITEM_A), empty_for(ITEM_A))
        self.assertEqual(self.project(), EMPTY)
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
                    for request in _flatten(self.plan(event("item", ITEM_B, 1, 4), SCHEMA)):
                        self.write(request, now=day(0))
                    self.write(self.catalog, now=day(0))
                    self.write(self.seed, now=day(0))
                    self.write(event("transition", ITEM_A, 2, 2, status="done"), now=day(0))
                    self.write(event("completion", ITEM_A, 2, 3, status="done", **proof_fields({})),
                               now=day(0))
                    receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_A, message_lookup=self.message)
                    proof = self.write(receipt, now=day(0))
                    candidate_id = self.catalog["id"]
                    removal = self.store.remove(candidate_id, "role:worker", now=day(removal_day))
                    if removal_day:
                        clock.return_value = day(32)
                        self.assertEqual(self.project(item=ITEM_A), empty_for(ITEM_A))
                        self.assertEqual(self.store._message(catalog.RETIREMENTS_QUEUE, proof["seq"])["id"],
                                         proof["id"])
                        self.assertIsNotNone(self.store._removed(catalog.QUEUE, removal["seq"]))

                    clock.return_value = day(first_expired)
                    self.reads.clear()
                    result = self.project(limit=1)
                    self.assertEqual([entry["item"] for entry in result["active"]], [ITEM_B])
                    self.assertEqual(result["stale"], [])
                    fresh_queries = [queue for queue, _, cursor in self.reads if cursor is None]
                    self.assertEqual(fresh_queries, [catalog.QUEUE, catalog.ABORTS_QUEUE,
                                                     catalog.ACTIVATIONS_QUEUE,
                                                     catalog.RETIREMENTS_QUEUE, catalog.QUEUE, "work"])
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
        receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_A, message_lookup=self.message)
        self.write(receipt)
        self.store.remove(self.catalog["id"], "role:worker")
        self.assertEqual(self.project(item=ITEM_A), empty_for(ITEM_A))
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
                    catalog.project_catalog(corrupted, SCHEMA, item=ITEM_A, message_lookup=self.message)
        def removed_receipt(args):
            page = self.query(args)
            if args["queue"] == catalog.RETIREMENTS_QUEUE and page["rows"]:
                row = dict(page["rows"][0])
                row.update(removed=True, author=None, message=None, removed_by="role:worker", removed_at="2035-01-01T00:00:00+00:00")
                page["rows"] = [row]
            return page
        with self.assertRaisesRegex(catalog.ConversionError, "removed"):
            catalog.project_catalog(removed_receipt, SCHEMA, item=ITEM_A, message_lookup=self.message)
        # Duplicate receipts are written before removal, when the candidate is still live.
        _, candidate, seed = self.plan(event("item", ITEM_B, 1, 9), SCHEMA)
        self.write(candidate)
        self.write(seed)
        self.write(event("transition", ITEM_B, 2, 10, status="done"))
        self.write(event("completion", ITEM_B, 2, 11, status="done", **proof_fields({})))
        second_receipt = catalog.retirement_write(self.query, SCHEMA, ITEM_B, message_lookup=self.message)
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
            catalog.retirement_write(self.query, SCHEMA, ITEM_A, message_lookup=self.message)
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
        self.assertEqual(self.project(item=ITEM_A), empty_for(ITEM_A))
        reopen = event("transition", ITEM_A, 3, 4, reason="Challenge completion")
        _, restore, transition = self.plan(reopen, SCHEMA, seed_event=self.seed["id"])
        self.assertNotEqual(restore["id"], self.catalog["id"])
        self.write(transition)
        self.write(event("transition", ITEM_A, 4, 5, status="doing", holder="role:worker"))
        self.assertEqual(self.plan_existing(), restore)
        self.write(restore)
        self.assertEqual(self.plan_existing(limit=1), restore)
        active, = self.project(item=ITEM_A)["active"]
        self.assertEqual(active["id"], restore["id"])
        self.reads.clear()
        listed = self.project()["active"]
        self.assertEqual([entry["id"] for entry in listed], [restore["id"]])
        # Validate both generations against one thread, still reading the proof.
        queues = [queue for queue, _, _ in self.reads]
        self.assertEqual(queues.count("work"), 1)
        self.assertEqual(queues.count(catalog.RETIREMENTS_QUEUE), 1)

    def test_continued_retires_only_with_exact_outgoing_edge(self):
        self.write(self.catalog)
        self.write(self.seed)
        self.write(event("transition", ITEM_A, 2, 2, status="continued"))
        self.write(event("completion", ITEM_A, 2, 3, status="continued"))
        with self.assertRaisesRegex(catalog.ConversionError, "no outgoing edge"):
            catalog.retirement_write(self.query, SCHEMA, ITEM_A, message_lookup=self.message)
        target = self.write(event("item", ITEM_B, 1, 4))
        edge = {"kind": "continuation", "source_item": ITEM_A, "source_event": "00000000000000000000000000000002", "source_rev": 2, "target_item": ITEM_B, "target_event": target["id"], "target_rev": 1}
        self.write({"queue": "work_lineage", "body": edge, "id": edge_id(ITEM_A, edge["source_event"], ITEM_B), "refs": [edge["source_event"], target["id"]]})
        receipt = self.retire(ITEM_A)
        self.store.remove(self.catalog["id"], "role:worker")
        self.assertEqual(self.project(item=ITEM_A), empty_for(ITEM_A))
        self.assertEqual(self.project(), EMPTY)

    def test_duplicate_candidates_across_pages_are_rejected(self):
        self.write({**self.catalog, "id": catalog.catalog_id(ITEM_A, self.seed["id"], 3)})
        self.write(self.catalog)
        self.write(self.seed)
        with self.assertRaisesRegex(catalog.ConversionError, "duplicate catalog candidate"):
            catalog.project_catalog(self.query, SCHEMA, limit=1, message_lookup=self.message)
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
                catalog.project_catalog(corrupt(**changes), SCHEMA, message_lookup=self.message)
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
                catalog.project_catalog(unauthorized_removal, SCHEMA, message_lookup=self.message)

    def test_complete_candidate_only_recovers_after_context_loss(self):
        # Multi-chunk candidate-only interruption: lose caller context, recover exact.
        face = "\N{GRINNING FACE}"
        work = event("item", ITEM_B, 1, 2, body=face * 32768, scope=face * 4000,
                     reason=face * 4000, title=face * 200, checks=[face * 256] * 64)
        chunks, candidate, work = self.plan(work, SCHEMA)
        self.assertGreater(len(chunks), 1)
        # Write chunks and candidate, lose context (no work yet).
        for chunk in chunks:
            self.write(chunk)
        self.write(candidate)
        del work
        # Caller context is lost; recovery must reconstruct exact ordered retries.
        plan = self.recover(ITEM_B)
        self.assertIsNone(plan["remove"])
        *recovered_chunks, recovered_candidate, recovered_work = plan["writes"]
        self.assertEqual([c["id"] for c in recovered_chunks], [c["id"] for c in chunks])
        self.assertEqual(recovered_candidate["id"], candidate["id"])
        self.assertEqual(recovered_candidate, candidate)
        # Exact retry of stored chunks succeeds idempotently.
        for request in plan["writes"]:
            self.write(request)
        verified = self.recover(ITEM_B)
        self.assertEqual(verified["writes"], ())
        self.assertEqual(verified["remove"], [{"id": c["id"]} for c in chunks])
        for removal in verified["remove"]:
            self.store.remove(removal["id"], "role:worker")
        self.assertIsNone(self.recover(ITEM_B))
        result = self.project()
        self.assertTrue(any(entry["item"] == ITEM_B for entry in result["active"]))

    def test_partial_intent_does_not_hide_verified_item(self):
        # ITEM_A is independently verified; ITEM_B has only a partial intent.
        self.write(self.catalog)
        self.write(self.seed)
        face = "\N{GRINNING FACE}"
        work = event("item", ITEM_B, 1, 2, body=face * 32768, scope=face * 4000,
                     reason=face * 4000, checks=[face * 256] * 64)
        chunks, candidate, work = self.plan(work, SCHEMA)
        self.assertGreater(len(chunks), 1)
        # Write only the first chunk: partial, never active.
        self.write(chunks[0])
        result = self.project()
        self.assertEqual([entry["item"] for entry in result["active"]], [ITEM_A])
        self.assertTrue(result["coverage_incomplete"])
        gaps = {entry["item"]: entry for entry in result["incomplete"]}
        self.assertIn(ITEM_B, gaps)
        # Partial without candidate reports missing_candidate; never active.
        self.assertEqual(gaps[ITEM_B]["reason"], "missing_candidate")
        self.assertFalse(gaps[ITEM_B]["recoverable"])
        # Recovery cannot reassemble a partial intent.
        with self.assertRaisesRegex(catalog.ConversionError, "incomplete"):
            self.recover(ITEM_B)
        # Verified item stays discoverable per-item as well.
        self.assertEqual([entry["item"] for entry in self.project(item=ITEM_A)["active"]], [ITEM_A])

    def abort(self, item=ITEM_B, **options):
        options.setdefault("message_lookup", self.message)
        return catalog.abort_activation(self.query, SCHEMA, item, **options)

    def test_abort_and_restart_after_each_partial_chunk_write_and_removal(self):
        def original():
            # Use real schema bounds and escaped JSON to span three actual chunks.
            return event("item", ITEM_B, 1, 2, body="\x01" * 32768, reason="\x01" * 16384)

        count = len(self.plan(original())[0])
        self.assertEqual(count, 3)
        for boundary in range(1, count):
            with self.subTest(written=boundary), tempfile.TemporaryDirectory() as root:
                def restart():
                    self.store = QueueStore(Path(root), parse_queues(QUEUES))
                restart()
                _write_all(self, self.plan(self.seed))

                def interrupt():
                    chunks, candidate, work = self.plan(original())
                    for chunk in chunks[:boundary]:
                        self.write(chunk)
                    return [chunk["id"] for chunk in chunks], candidate["id"], work["id"]

                ids, candidate_id, abandoned_id = interrupt()
                restart()
                with self.assertRaisesRegex(catalog.ConversionError, "missing chunks"):
                    self.recover(ITEM_B)
                fresh = event("item", ITEM_B, 1, 3, body="A new request")
                with self.assertRaisesRegex(catalog.ConversionError, "recover or abort"):
                    self.plan(fresh)
                plan = self.abort()
                self.assertIsNone(plan["remove"])
                receipt, = plan["writes"]
                self.assertEqual(receipt["queue"], catalog.ABORTS_QUEUE)
                self.assertEqual(receipt["refs"], [])
                self.assertEqual(receipt["body"], {"kind": "abort", "item": ITEM_B, "seed_event": abandoned_id,
                                                  "candidate": candidate_id, "event_id": abandoned_id, "count": count,
                                                  "digest": hashlib.sha256(canonical(original())).hexdigest()})
                with self.assertRaises(Denied):
                    self.store.append(receipt["queue"], receipt["body"], "operator", id=receipt["id"])
                self.assertEqual(self.abort(), plan)  # No receipt persisted after an uncertain attempt.
                self.write(receipt)  # Lose its response as well as the plan.
                receipt_id = receipt["id"]
                del receipt, plan
                with self.assertRaises(Denied):
                    self.store.remove(receipt_id, "host")
                revised = {**original(), "body": {**fresh["body"], "title": "Changed request and count"}}
                for work in (original(), revised):
                    with self.assertRaisesRegex(catalog.ConversionError, "attempt was aborted"):
                        self.plan(work)
                with self.assertRaisesRegex(catalog.ConversionError, "finish.*abort cleanup"):
                    self.plan(fresh)

                for removed in range(boundary + 1):
                    restart()
                    projected = self.project(limit=1)
                    self.assertEqual([entry["item"] for entry in projected["active"]], [ITEM_A])
                    self.assertTrue(projected["coverage_incomplete"])
                    gap, = projected["incomplete"]
                    self.assertEqual((gap["id"], gap["reason"], gap["recoverable"]),
                                     (candidate_id, "abort_cleanup", True))
                    remaining = ids[removed:boundary] or [receipt_id]
                    recovered = self.recover(ITEM_B)
                    self.assertEqual(recovered, {"writes": (), "remove": [{"id": id_} for id_ in remaining]})
                    self.store.remove(recovered["remove"][0]["id"], "role:worker")
                    del recovered  # Includes interruption after the last chunk and receipt removals.

                restart()
                self.assertIsNone(self.recover(ITEM_B))
                self.assertEqual(self.project(item=ITEM_B), empty_for(ITEM_B))
                projected = self.project()
                self.assertEqual([entry["item"] for entry in projected["active"]], [ITEM_A])
                self.assertFalse(projected["coverage_incomplete"])
                for work in (original(), revised):
                    with self.assertRaisesRegex(catalog.ConversionError, "attempt was aborted"):
                        self.plan(work)
                new = self.plan(fresh)
                self.assertTrue(set(ids).isdisjoint(chunk["id"] for chunk in new[0]))
                _write_all(self, new)
                active, = self.project(item=ITEM_B)["active"]
                self.assertEqual(active["id"], new[1]["id"])
                self.assertNotEqual(active["id"], candidate_id)

    def test_cleaned_aborts_do_not_spend_the_active_page_budget(self):
        bounds = {"limit": 2, "page_limit": 1}
        _write_all(self, self.plan(self.seed, **bounds))
        baseline = self.project(**bounds)
        self.assertEqual([entry["item"] for entry in baseline["active"]], [ITEM_A])
        for seq in range(2, 6):
            abandoned = event("item", ITEM_B, 1, seq, body="\x01" * 32768)
            chunks, _, _ = self.plan(abandoned, **bounds)
            self.assertGreater(len(chunks), 1)
            self.write(chunks[0])
            receipt, = self.abort(**bounds)["writes"]
            self.write(receipt)
            for expected in (chunks[0]["id"], receipt["id"]):
                cleanup = catalog.recover_activation(self.query, SCHEMA, ITEM_B, message_lookup=self.message, **bounds)
                self.assertEqual(cleanup, {"writes": (), "remove": [{"id": expected}]})
                self.store.remove(expected, "role:worker")
            self.assertEqual(self.project(**bounds), baseline)
            with self.assertRaisesRegex(catalog.ConversionError, "attempt was aborted"):
                self.plan(abandoned, **bounds)
        fresh = event("item", ITEM_B, 1, 6)
        _write_all(self, self.plan(fresh, **bounds))
        self.assertCountEqual([entry["item"] for entry in self.project(**bounds)["active"]], [ITEM_A, ITEM_B])

    def test_live_abort_query_skips_more_removed_receipts_than_page_budget(self):
        for serial in range(QUERY_MAX_ROWS + 1):
            candidate = f"{serial + 1:032x}"
            event_id = f"{serial + 0x1001:032x}"
            seed_event = f"{serial + 0x2001:032x}"
            identifier = catalog.activation_abort_id(candidate, event_id)
            request = {
                "queue": catalog.ABORTS_QUEUE,
                "id": identifier,
                "refs": [],
                "body": {
                    "kind": "abort", "item": ITEM_B, "seed_event": seed_event,
                    "candidate": candidate, "event_id": event_id, "count": 2,
                    "digest": "a" * 64,
                },
            }
            self.assertEqual(self.write(request)["id"], identifier)
            self.store.remove(identifier, "role:worker")

        self.assertEqual(catalog._abort_receipts(self.query, None, limit=QUERY_MAX_ROWS, page_limit=1), {})

        default_page = self.query({
            "queue": catalog.ABORTS_QUEUE,
            "query": {
                "scope": {"field": "body.kind", "value": "abort"},
                "select": ["seq", "id", "removed"], "limit": 1,
            },
        })
        self.assertTrue(default_page["rows"])
        self.assertIs(default_page["rows"][0]["removed"], True)

    def test_exact_abort_lookup_ignores_both_axes_of_newer_tombstones(self):
        work = event("transition", ITEM_A, 3, 4, reason="Challenge completion")
        options = {"seed_event": self.seed["id"], "limit": QUERY_MAX_ROWS, "page_limit": 1}
        chunks, candidate, _ = self.plan(work, **options)
        # A retry may shrink its payload; the receipt still binds the same attempt.
        attempt = {**chunks[0]["body"], "count": 2, "digest": "a" * 64}
        receipt = catalog._abort_request(attempt)
        self.write(receipt)
        for field in ("event_id", "candidate"):
            for serial in range(0x100, 0x101 + QUERY_MAX_ROWS):
                newer = catalog._abort_request({**attempt, field: f"{serial:032x}"})
                self.write(newer)
                self.store.remove(newer["id"], "role:worker")

        for state in ("live", "removed"):
            with self.subTest(state=state), patch.object(self.store, "message", wraps=self.store.message) as lookup:
                if state == "removed":
                    self.store.remove(receipt["id"], "role:worker")
                self.reads.clear()
                with self.assertRaisesRegex(catalog.ConversionError, "attempt was aborted"):
                    self.plan(work, **options)
                lookup.assert_called_once_with(receipt["id"], "role:worker")
                self.assertEqual(self.reads, [])

        # A fresh event can start and resume an intent for the same candidate.
        fresh = {**work, "id": "f" * 32}
        plan = self.plan(fresh, **options)
        self.assertEqual(plan[1], candidate)
        self.write(plan[0][0])
        self.assertEqual(self.plan(fresh, **options), plan)

    def test_exact_chunk_lookup_survives_candidate_backlog(self):
        seed = self.seed["id"]
        reopen = event("transition", ITEM_A, 3, 4, body="\x01" * 32768, reason="Challenge completion")
        candidate = catalog.catalog_id(ITEM_A, seed, 3)
        oldest = catalog.activation_chunk_id(candidate, reopen["id"], 0)
        # Populate the retained state of cleaned partial reopens, oldest first.
        # Each attempt shares a candidate but has a fresh work event and abort id.
        for serial in range(QUERY_MAX_ROWS + 2):
            work = reopen if serial == 0 else {**reopen, "id": f"{0x100 + serial:032x}"}
            (first, _), _, _ = catalog._activation_writes(work, SCHEMA, seed_event=seed)
            receipt = catalog._abort_request(first["body"])
            self.write(first)
            self.write(receipt)
            self.store.remove(first["id"], "role:worker")
            self.store.remove(receipt["id"], "role:worker")

        # A new attempt needs only the live discovery page and its own exact ids.
        fresh = {**reopen, "id": "f" * 32}
        self.reads.clear()
        with patch.object(self.store, "message", wraps=self.store.message) as lookup:
            chunks, restore, _ = self.plan(fresh, seed_event=seed, limit=QUERY_MAX_ROWS, page_limit=1)
            self.assertEqual(restore["id"], candidate)
            self.assertEqual(lookup.call_count, 1 + len(chunks))
        activation_reads = [(scope, cursor) for queue, scope, cursor in self.reads
                            if queue == catalog.ACTIVATIONS_QUEUE]
        self.assertEqual(activation_reads, [({"field": "body.item", "value": ITEM_A}, None)])

        # An exact read of the oldest retained part needs just one point lookup.
        with patch.object(self.store, "message", wraps=self.store.message) as lookup:
            self.assertEqual(catalog._attempt_tombstones(self.message, {oldest}), {oldest})
            lookup.assert_called_once_with(oldest, "role:worker")

    def test_missing_chunk_lookup_requires_absence_or_authorized_removal(self):
        first, = self.chunks
        identifier = first["id"]
        self.write(first)

        def omit_chunk(args):
            page = self.query(args)
            return {**page, "rows": []} if args["queue"] == catalog.ACTIVATIONS_QUEUE else page

        with self.assertRaisesRegex(catalog.ConversionError, "live.*missing from the indexed query"):
            catalog.activation_writes(omit_chunk, self.seed, SCHEMA, message_lookup=self.message)

        removed = self.store.remove(identifier, "role:worker")
        read_message = self.message
        for fact, error in (
            (removed, "chunk ids have already been removed"),
            ({**removed, "queue": "work"}, "out-of-scope"),
            ({**removed, "id": self.seed["id"]}, "out-of-scope"),
            ({**removed, "seq": True}, "out-of-scope"),
            ({**removed, "removed": False}, "authorized worker removal"),
            ({**removed, "removed": {**removed["removed"], "by": "host"}}, "authorized worker removal"),
            ({**removed, "removed": {**removed["removed"], "id": self.seed["id"]}}, "authorized worker removal"),
            ({**removed, "removed": {**removed["removed"], "at": "invalid"}}, "removal time"),
        ):
            with self.subTest(fact=fact), self.assertRaisesRegex(catalog.ConversionError, error):
                catalog.activation_writes(self.query, self.seed, SCHEMA, message_lookup=(
                    lambda key: fact if key == identifier else read_message(key)))

        def denied(key):
            if key == identifier:
                raise Denied("point read denied")
            return read_message(key)

        with self.assertRaisesRegex(catalog.ConversionError, "chunk lookup is unavailable"):
            catalog.activation_writes(self.query, self.seed, SCHEMA, message_lookup=denied)

    def test_exact_abort_lookup_fails_closed_when_unavailable(self):
        with self.assertRaisesRegex(catalog.ConversionError, "abort lookup is unavailable"):
            catalog.activation_writes(self.query, self.seed, SCHEMA)
        for denial in ("Message is not due yet", f"No message {self.seed['id']}"):
            with self.subTest(denial=denial), patch.object(self.store, "message", side_effect=Denied(denial)):
                with self.assertRaisesRegex(catalog.ConversionError, "abort lookup is unavailable"):
                    self.plan(self.seed)
        self.assertEqual(self.reads, [])

    def test_abort_tombstone_point_read_survives_candidate_backlogs(self):
        chunks, candidate, work = self.partial_abort_fixture()
        receipt, = self.abort()["writes"]
        self.write(receipt)
        abort_id = receipt["id"]
        self.store.remove(abort_id, "role:worker")
        base = receipt["body"]
        for serial in range(0x200, 0x201 + QUERY_MAX_ROWS):
            newer = catalog._abort_request({**base, "event_id": f"{serial:032x}"})
            self.write(newer)
            self.store.remove(newer["id"], "role:worker")
        for serial in range(0x300, 0x301 + QUERY_MAX_ROWS):
            newer = catalog._abort_request({**base, "candidate": f"{serial:032x}"})
            self.write(newer)
            self.store.remove(newer["id"], "role:worker")
        bounds = {"limit": QUERY_MAX_ROWS, "page_limit": 1}
        for reader_name, call in (
            ("recover", lambda: self.recover(ITEM_B, **bounds)),
            ("abort", lambda: self.abort(ITEM_B, **bounds)),
            ("project_item", lambda: self.project(item=ITEM_B, **bounds)),
            ("project_global", lambda: self.project(**bounds)),
        ):
            with self.subTest(reader=reader_name), patch.object(
                    self.store, "message", wraps=self.store.message) as lookup:
                self.reads.clear()
                with self.assertRaisesRegex(catalog.ConversionError,
                                            "live chunks after receipt removal"):
                    call()
                lookup.assert_any_call(abort_id, "role:worker")
                abort_scopes = [scope["field"] for queue, scope, _ in self.reads
                                if queue == catalog.ABORTS_QUEUE]
                self.assertNotIn("body.candidate", abort_scopes)
                self.assertNotIn("body.event_id", abort_scopes)
                for _, scope, _ in [entry for entry in self.reads
                                    if entry[0] == catalog.ABORTS_QUEUE]:
                    self.assertIn(scope["field"], ("body.kind", "body.item"))
        self.store.remove(chunks[0]["id"], "role:worker")
        self.write(candidate)
        self.write(work)
        with patch.object(self.store, "message", wraps=self.store.message) as lookup:
            self.reads.clear()
            with self.assertRaisesRegex(catalog.ConversionError,
                                        "aborted catalog activation conflicts with the work thread"):
                self.project(item=ITEM_B, **bounds)
            lookup.assert_any_call(abort_id, "role:worker")
            abort_scopes = [scope["field"] for queue, scope, _ in self.reads
                            if queue == catalog.ABORTS_QUEUE]
            self.assertNotIn("body.candidate", abort_scopes)
            self.assertNotIn("body.event_id", abort_scopes)

    def test_exact_abort_lookup_requires_matching_live_or_removal_evidence(self):
        receipt = catalog._abort_request({**self.chunks[0]["body"], "count": 2})
        live = self.write(receipt)
        removed = self.store.remove(receipt["id"], "role:worker")
        for fact, error in (
            ({**live, "queue": "work"}, "out-of-scope"),
            ({**live, "id": self.seed["id"]}, "out-of-scope"),
            ({**live, "author": "host"}, "unauthorized"),
            ({**live, "refs": [self.seed["id"]]}, "does not match"),
            ({**live, "body": {**live["body"], "candidate": "f" * 32}}, "does not match"),
            ({**live, "body": {**live["body"], "event_id": "f" * 32}}, "does not match"),
            ({**removed, "body": live["body"]}, "authorized worker removal"),
            ({**removed, "removed": {**removed["removed"], "by": "host"}}, "authorized worker removal"),
            ({**removed, "removed": {**removed["removed"], "id": "f" * 32}}, "authorized worker removal"),
            ({**removed, "removed": {**removed["removed"], "at": "invalid"}}, "removal time"),
        ):
            with self.subTest(fact=fact), patch.object(self.store, "message", return_value=fact):
                with self.assertRaisesRegex(catalog.ConversionError, error):
                    self.plan(self.seed)
        self.assertEqual(self.reads, [])

    def partial_abort_fixture(self, *, complete=False):
        work = event("item", ITEM_B, 1, 2, body="\N{GRINNING FACE}" * 32768,
                     scope="\N{GRINNING FACE}" * 4000, checks=["\N{GRINNING FACE}" * 256] * 10)
        chunks, candidate, work = self.plan(work)
        self.assertEqual(len(chunks), 2)
        for chunk in (chunks if complete else chunks[:1]):
            self.write(chunk)
        return chunks, candidate, work

    def test_abort_refuses_any_existing_candidate_or_work_event(self):
        for obstacle, error in (("complete", "requires a partial intent"),
                                ("candidate", "existing candidate"), ("work", "existing work event"),
                                ("incomplete_thread", "missing its immediate completion")):
            with self.subTest(obstacle=obstacle), tempfile.TemporaryDirectory() as root:
                self.store = QueueStore(Path(root), parse_queues(QUEUES))
                _, candidate, work = self.partial_abort_fixture(complete=obstacle == "complete")
                if obstacle == "incomplete_thread":
                    self.write(event("item", ITEM_B, 1, 3))
                    self.write(event("transition", ITEM_B, 2, 4, status="done"))
                elif obstacle != "complete":
                    self.write(candidate if obstacle == "candidate" else work)
                with self.assertRaisesRegex(catalog.ConversionError, error):
                    self.abort()

    def test_abort_receipt_validation_fails_closed(self):
        chunks, candidate, work = self.partial_abort_fixture()
        receipt, = self.abort()["writes"]
        self.write(receipt)
        for change, error in (({"message": None}, "exact body and refs"),
                              ({"author": "host"}, "unauthorized"),
                              ({"id": "f" * 32}, "does not match"),
                              ({"refs": [self.seed["id"]]}, "does not match"),
                              ({"count": 1}, "does not match"),
                              ({"digest": "f" * 64}, "conflicts with live intent")):
            def corrupt(args):
                page = self.query(args)
                if args["queue"] == catalog.ABORTS_QUEUE and page["rows"]:
                    row = page["rows"][0]
                    for key, value in change.items():
                        if key in ("id", "author", "message"):
                            row[key] = value
                        elif key == "refs":
                            row["message"][key] = value
                        else:
                            row["message"]["body"][key] = value
                return page
            with self.subTest(change=change):
                for reader in (catalog.project_catalog, catalog.recover_activation, catalog.abort_activation):
                    with self.assertRaisesRegex(catalog.ConversionError, error):
                        reader(corrupt, SCHEMA, item=ITEM_B, message_lookup=self.message)
        # An uncertain absence is not evidence for proceeding or removing anything.
        def uncertain(args):
            if args["queue"] == catalog.ABORTS_QUEUE:
                return {**self.query(args), "rows": [], "pending": True, "more": None, "next": "not-exhausted"}
            return self.query(args)
        with self.assertRaisesRegex(catalog.ConversionError, "exceeds 1 pages"):
            catalog.recover_activation(uncertain, SCHEMA, ITEM_B, message_lookup=self.message, page_limit=1)

        conflict = {**receipt, "body": {**receipt["body"], "digest": "f" * 64}}
        with self.assertRaisesRegex(Denied, "different content"):
            self.write(conflict)
        self.store.remove(receipt["id"], "role:worker")  # Deliberately break the removal order.
        self.assertNotIn("body", self.write(receipt))  # Bodyless retry is not live authorization.
        for reader in (self.recover, self.abort):
            with self.assertRaisesRegex(catalog.ConversionError, "live chunks after receipt removal"):
                reader(ITEM_B)
        with self.assertRaisesRegex(catalog.ConversionError, "live chunks after receipt removal"):
            self.project()
        # Even if a caller disobeys the protocol and sends saved writes with
        # no live chunks left, a retained abort cannot become active work.
        self.store.remove(chunks[0]["id"], "role:worker")
        self.write(candidate)
        self.write(work)
        with self.assertRaisesRegex(catalog.ConversionError, "aborted catalog activation conflicts with the work thread"):
            self.project()

    def test_aborted_reopen_can_restart_with_the_same_candidate_but_not_the_same_event(self):
        description = "\N{GRINNING FACE}" * 32768
        _, candidate, seed = self.plan(event("item", ITEM_B, 1, 2, body=description))
        self.write(candidate)
        self.write(seed)
        self.write(event("transition", ITEM_B, 2, 3, status="done", body=description))
        self.write(event("completion", ITEM_B, 2, 4, status="done", body=description, **proof_fields({})))
        self.retire(ITEM_B)
        self.store.remove(candidate["id"], "role:worker")
        reopen = event("transition", ITEM_B, 3, 5, body=description, reason="Challenge completion",
                       checks=["\N{GRINNING FACE}" * 256] * 20)
        chunks, restore, work = self.plan(reopen, seed_event=seed["id"])
        self.assertEqual(len(chunks), 2)
        self.write(chunks[0])
        receipt, = self.abort()["writes"]
        self.write(receipt)
        for id_ in (chunks[0]["id"], receipt["id"]):
            self.assertEqual(self.recover(ITEM_B), {"writes": (), "remove": [{"id": id_}]})
            self.store.remove(id_, "role:worker")
        self.assertEqual(self.project(item=ITEM_B), empty_for(ITEM_B))
        # Candidate id is unchanged, even if a revised retry changes its digest and part count.
        revised = {**work, "body": {**work["body"], "checks": []}}
        for request in (work, revised):
            with self.assertRaisesRegex(catalog.ConversionError, "attempt was aborted"):
                self.plan(request, seed_event=seed["id"])
        fresh = self.plan({**work, "id": "e" * 32}, seed_event=seed["id"])
        self.assertEqual(fresh[1], restore)
        self.assertTrue({chunk["id"] for chunk in fresh[0]}.isdisjoint(chunk["id"] for chunk in chunks))
        _write_all(self, fresh)
        self.assertEqual([entry["id"] for entry in self.project()["active"]], [restore["id"]])

    def test_orphan_intent_with_verified_item_stays_visible(self):
        self.write(self.catalog)
        self.write(self.seed)
        chunks, candidate, work = self.plan(event("item", ITEM_B, 1, 2), SCHEMA)
        for chunk in chunks:
            self.write(chunk)
        # Orphan: chunks without candidate or work.
        result = self.project()
        self.assertEqual([entry["item"] for entry in result["active"]], [ITEM_A])
        self.assertTrue(result["coverage_incomplete"])
        gap = next(entry for entry in result["incomplete"] if entry["item"] == ITEM_B)
        self.assertEqual((gap["reason"], gap["recoverable"]), ("missing_candidate", True))

    def test_work_present_with_missing_candidate_and_partial_cleanup(self):
        # Write chunks and work but skip the candidate (orphan verified).
        face = "\N{GRINNING FACE}"
        big = event("item", ITEM_B, 1, 2, body=face * 32768, scope=face * 4000,
                    reason=face * 1000, checks=[face * 200] * 32)
        chunks, candidate, work = self.plan(big, SCHEMA)
        self.assertGreater(len(chunks), 1)
        for chunk in chunks:
            self.write(chunk)
        self.write(work)
        # Simulate interrupted cleanup while the candidate write was lost.
        self.store.remove(chunks[0]["id"], "role:worker")
        result = self.project()
        self.assertEqual([entry["item"] for entry in result["active"]], [])
        self.assertTrue(result["coverage_incomplete"])
        gap, = [entry for entry in result["incomplete"] if entry["item"] == ITEM_B]
        self.assertEqual((gap["reason"], gap["recoverable"]), ("missing_candidate", True))
        plan = self.recover(ITEM_B)
        # The exact work event proves this partial intent; recover the candidate
        # and remove only remaining chunks, never reusing the removed part id.
        self.assertEqual(plan["writes"], (candidate,))
        self.assertEqual(plan["remove"], [{"id": chunk["id"]} for chunk in chunks[1:]])
        self.assertNotIn(chunks[0]["id"], [r["id"] for r in plan["remove"]])
        for request in plan["writes"]:
            self.write(request)
        # Candidate is now present and work already verified: only removals.
        plan2 = self.recover(ITEM_B)
        self.assertEqual(plan2["writes"], ())
        self.assertEqual(plan2["remove"], [{"id": chunk["id"]} for chunk in chunks[1:]])
        for removal in plan2["remove"]:
            self.store.remove(removal["id"], "role:worker")
        self.assertIsNone(self.recover(ITEM_B))
        self.assertEqual([entry["item"] for entry in self.project()["active"]], [ITEM_B])

    def test_malformed_chunks_rejected(self):
        self.write(self.catalog)
        self.write(self.seed)
        face = "\N{GRINNING FACE}"
        work = event("item", ITEM_B, 1, 2, body=face * 32768, scope=face * 4000,
                     reason=face * 2000, checks=[face * 200] * 32)
        chunks, candidate, work = self.plan(work, SCHEMA)
        self.assertGreater(len(chunks), 1)
        for chunk in chunks:
            self.write(chunk)
        # Corrupt chunk framing: not divisible by 4.
        def bad_framing(args):
            page = self.query(args)
            if args["queue"] == catalog.ACTIVATIONS_QUEUE and page["rows"]:
                for row in page["rows"]:
                    if "message" in row and isinstance(row.get("message"), dict):
                        row["message"]["body"]["chunk"] = "ABC"
            return page
        with self.assertRaisesRegex(catalog.ConversionError, "size bound|encoding"):
            catalog.recover_activation(bad_framing, SCHEMA, ITEM_B, message_lookup=self.message)
        # Corrupt digest: valid hex but mismatched.
        def bad_digest(args):
            page = self.query(args)
            if args["queue"] == catalog.ACTIVATIONS_QUEUE and page["rows"]:
                for row in page["rows"]:
                    if "message" in row and isinstance(row.get("message"), dict):
                        row["message"]["body"]["digest"] = "0" * 64
            return page
        with self.assertRaisesRegex(catalog.ConversionError, "does not match"):
            catalog.recover_activation(bad_digest, SCHEMA, ITEM_B, message_lookup=self.message)
        # Corrupt part index: duplicate part.
        def duplicate_part(args):
            page = self.query(args)
            if args["queue"] == catalog.ACTIVATIONS_QUEUE and page["rows"]:
                for row in page["rows"]:
                    if "message" in row and isinstance(row.get("message"), dict):
                        row["message"]["body"]["part"] = 0
                        row["id"] = catalog.activation_chunk_id(candidate["id"], work["id"], 0)
            return page
        # Single-chunk duplicate is still detected via grouping or id mismatch.
        with self.assertRaisesRegex(catalog.ConversionError, "duplicate|does not match|conflicting"):
            catalog.recover_activation(duplicate_part, SCHEMA, ITEM_B, message_lookup=self.message)
        # Global discovery still fails closed for ambiguous metadata.
        def ambiguous(args):
            page = self.query(args)
            if args["queue"] == catalog.ACTIVATIONS_QUEUE and page["rows"]:
                row = page["rows"][0]
                if "message" not in row:
                    row["body.candidate"] = "f" * 32
            return page
        with self.assertRaisesRegex(catalog.ConversionError, "does not match"):
            catalog.project_catalog(ambiguous, SCHEMA, message_lookup=self.message)

    def test_page_bounded_metadata_listing(self):
        # Global discovery must not fetch payloads; each chunk with message fits the page.
        face = "\N{GRINNING FACE}"
        work = event("item", ITEM_B, 1, 2, body=face * 20000, scope=face * 2000)
        chunks, candidate, work = self.plan(work, SCHEMA)
        for chunk in chunks:
            self.write(chunk)
        self.write(self.catalog)
        self.write(self.seed)
        self.reads.clear()
        result = self.project()
        self.assertTrue(result["coverage_incomplete"])
        # All activation reads for discovery select only small metadata.
        for queue, scope, cursor in self.reads:
            if queue != catalog.ACTIVATIONS_QUEUE:
                continue
            # The test harness records scope; select is asserted via direct query.
            self.assertIn(scope["field"], ("body.kind", "body.item"))
        # Directly verify the metadata select excludes message and chunk.
        from mizu.kernel.queue_query import MAX_BYTES as _MAX_BYTES
        import json as _json
        page = query_queue(self.store, catalog.ACTIVATIONS_QUEUE, "role:worker",
                           query={"scope": {"field": "body.kind", "value": "activation"},
                                  "select": catalog.ACTIVATION_METADATA_SELECT, "limit": 64})
        for row in page["rows"]:
            self.assertNotIn("message", row)
            self.assertNotIn("body.chunk", row)
        # Each exact chunk query with message fits the page.
        for chunk in chunks:
            exact = query_queue(self.store, catalog.ACTIVATIONS_QUEUE, "role:worker",
                                query={"scope": {"field": "body.candidate", "value": candidate["id"]},
                                       "select": ["seq", "queue", "id", "author", "removed", "removed_by",
                                                  "removed_at", "deliver_at", "replaces", "replaced_by", "message"],
                                       "limit": 64})
            self.assertTrue(exact["rows"])
            self.assertLessEqual(len(_json.dumps(exact).encode("utf-8")), _MAX_BYTES)

    def test_operator_and_host_can_read_activations(self):
        chunks, candidate, work = self.plan(event("item", ITEM_B, 1, 2), SCHEMA)
        for chunk in chunks:
            self.write(chunk)
        for actor in ("operator", "host", "role:worker", "role:auditor"):
            page = query_queue(self.store, catalog.ACTIVATIONS_QUEUE, actor,
                               query={"scope": {"field": "body.item", "value": ITEM_B},
                                      "select": catalog.ACTIVATION_METADATA_SELECT, "limit": 64})
            self.assertTrue(page["rows"])
