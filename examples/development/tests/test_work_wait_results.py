"""The example receipt result contract and its declared queue."""
import hashlib
from pathlib import Path
import sys
import tempfile
import tomllib
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from mizu.errors import Denied
from mizu.fs import canonical, digest, loads_finite
from mizu.kernel import QueueStore, parse_queues
from mizu.kernel.queue_query import query_queue
from mizu.message_acks import Source, UnitHandoffs

DEVELOPMENT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
    from examples.development.work_wait_results import (
        ACK_QUEUE, MAX_DETAIL, QUEUE, build_result, process_ack, read_current_results, validate_result,
    )

WORKER = "role:worker"
UNBOUND_DELIVERY = {"delivery_schema": 1, "delivery": "null\n"}
STAMP = "2026-01-01T00:00:00+00:00"
ITEM = "wi_" + "1" * 32
WAIT = "2" * 32
PREDECESSOR = "3" * 32
PUBLICATION = "a" * 64
SHA = "b" * 40


def wait_body(kind="publication_ci", rev=1):
    return {"kind": "wait", "item": ITEM, "rev": rev, "status": "blocked", "title": "Example",
            "body": f'{{ "snapshot_relation": "exact", "kind": "{kind}" }}'}


def wait_event(kind="publication_ci", rev=1):
    return {"queue": "work", "id": WAIT, "refs": [PREDECESSOR], "body": wait_body(kind, rev)}


def build(kind="ci", event=None, detail=None, *, holder=WORKER, observed_at=STAMP):
    return build_result(kind, wait_event() if event is None else event, holder=holder, observed_at=observed_at,
                        detail={"publication_id": PUBLICATION} if detail is None else detail)


def envelope(result):
    return {"queue": QUEUE, "author": "host", **result}


def sha256(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class WaitResultShape(unittest.TestCase):
    def test_identity_and_detail_preserve_source_values(self):
        detail = {"publication_id": PUBLICATION, "sha": SHA,
                  "checks": [{"check": "test", "state": "success", "run": "é"}],
                  "record_digest": "c" * 64, "trust": "external-untrusted"}
        result = build(detail=detail)
        text = ('{"checks":[{"check":"test","run":"é","state":"success"}],'
                f'"publication_id":"{PUBLICATION}","record_digest":"{"c" * 64}",'
                f'"sha":"{SHA}","trust":"external-untrusted"}}\n')
        source_digest = sha256(text)
        self.assertEqual(result, {
            "id": sha256(f'["work-wait-result-v1","ci","{WAIT}","{source_digest}"]\n')[:32],
            "refs": [WAIT],
            "body": {"kind": "ci", "work_item": ITEM, "wait_event": WAIT, "wait_rev": 1,
                     "holder": WORKER, "observed_at": STAMP, "source_digest": source_digest,
                     "wait_digest": sha256('{"kind":"publication_ci","snapshot_relation":"exact"}\n'),
                     "detail": text},
        })
        self.assertEqual(result, build(detail=dict(reversed(list(detail.items())))))
        self.assertEqual(validate_result(envelope(result), wait_event(), holder=WORKER), detail)
        for other in (build("publication_recorded", detail=detail),
                      build(event={**wait_event(), "id": "4" * 32}, detail=detail),
                      build(detail={**detail, "sha": "d" * 40})):
            self.assertNotEqual(other["id"], result["id"])

        endpoints = {"head": {"repo": "sample/project", "ref": "refs/heads/feature", "sha": SHA},
                     "base": {"repo": "sample/project", "ref": "refs/heads/main", "sha": "a" * 40}}
        detail = {"trust": "external-untrusted", "wait": {"publication_id": PUBLICATION, **endpoints}}
        event = wait_event("proposal_merged", rev=256)
        merged = build("proposal_merged", event, detail)
        self.assertEqual(validate_result(envelope(merged), event, holder=WORKER), detail)
        with self.assertRaises(ValueError):
            build("publication_recorded", wait_event("ci"))

    def test_refuses_forged_bindings_and_preserves_endpoint_detail(self):
        row = envelope(build())
        for changed in ({"queue": "work"}, {"author": WORKER}, {"id": "0" * 32}, {"refs": []},
                        {"refs": [PREDECESSOR]}, {"refs": [WAIT, PREDECESSOR]}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                validate_result({**row, **changed}, wait_event(), holder=WORKER)
        for changed in ({"wait_event": PREDECESSOR}, {"work_item": "wi_" + "0" * 32},
                        {"holder": "role:other"}, {"wait_rev": True}, {"wait_rev": 2},
                        {"wait_digest": "0" * 64}, {"source_digest": "0" * 64},
                        {"detail": '{"publication_id":"different"}\n'}, {"extra": True}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                validate_result({**row, "body": {**row["body"], **changed}}, wait_event(), holder=WORKER)
        for event in ({**wait_event(), "id": PREDECESSOR}, wait_event("ci"), wait_event(rev=2),
                      {**wait_event(), "body": {**wait_body(), "kind": "transition"}}):
            with self.subTest(event=event), self.assertRaises(ValueError):
                validate_result(row, event, holder=WORKER)
        for text in ('{"x": 1}\n', '{"x":1,"x":1}\n', '{"x":1e9999}\n', '[]\n'):
            source_digest = sha256(text)
            body = {**row["body"], "detail": text, "source_digest": source_digest}
            altered = {**row, "body": body,
                       "id": sha256(f'["work-wait-result-v1","ci","{WAIT}","{source_digest}"]\n')[:32]}
            with self.subTest(text=text), self.assertRaises(ValueError):
                validate_result(altered, wait_event(), holder=WORKER)

    def test_revision_ceiling_matches_work_records(self):
        with patch.object(sys, "path", [str(DEVELOPMENT), *sys.path]):
            from mizu_development import work_records
            from examples.development.work_wait_results import MAX_REVISIONS as RESULT_MAX
        self.assertEqual(work_records.MAX_REVISIONS, 256)
        self.assertEqual(RESULT_MAX, work_records.MAX_REVISIONS)
        event = wait_event(rev=work_records.MAX_REVISIONS)
        result = build(event=event)
        self.assertEqual(result["body"]["wait_rev"], work_records.MAX_REVISIONS)
        self.assertEqual(validate_result(envelope(result), event, holder=WORKER),
                         {"publication_id": PUBLICATION})
        with self.assertRaises(ValueError):
            build(event=wait_event(rev=work_records.MAX_REVISIONS + 1))

    def test_bounds_and_types(self):
        for rev in (0, 257, True, "1"):
            with self.subTest(rev=rev), self.assertRaises(ValueError):
                build(event=wait_event(rev=rev))
        for holder in ("worker", "role:*", "role:UPPER"):
            with self.subTest(holder=holder), self.assertRaises(ValueError):
                build(holder=holder)
        for stamp in ("2026-01-01T00:00:00", STAMP + "0" * 64):
            with self.subTest(stamp=stamp), self.assertRaises(ValueError):
                build(observed_at=stamp)
        for char in ("x", "é"):
            count, remainder = divmod(MAX_DETAIL - len('{"a":""}\n'), len(char.encode("utf-8")))
            value = char * count + "x" * remainder
            result = build(detail={"a": value})
            self.assertEqual(len(result["body"]["detail"].encode("utf-8")), MAX_DETAIL)
            self.assertEqual(validate_result(envelope(result), wait_event(), holder=WORKER), {"a": value})
            with self.assertRaises(ValueError):
                build(detail={"a": value + char})
            overflow = {**result["body"], "detail": result["body"]["detail"].replace(value, value + char)}
            with self.assertRaises(ValueError):
                validate_result(envelope({**result, "body": overflow}), wait_event(), holder=WORKER)


class DeclaredWaitResults(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        example = Path(__file__).resolve().parents[1]
        with patch.object(sys, "path", [str(example), *sys.path]):
            from examples.development import work_view
        cls.view = work_view
        declarations = tomllib.loads((example / "queues.toml").read_text(encoding="utf-8"))["queues"]
        cls.queues = parse_queues(declarations)
        cls.work_schema = declarations["work"]["schema"]

    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.store = QueueStore(self.root, self.queues)
        self.store.append("work", {"kind": "item", "item": ITEM, "rev": 1, "title": "Example",
                                   "status": "open"}, WORKER, id="0" * 32)
        self.store.append("work", {"kind": "transition", **UNBOUND_DELIVERY, "item": ITEM, "rev": 2, "title": "Example",
                                   "status": "blocked", "holder": WORKER}, WORKER,
                          id=PREDECESSOR, refs=["0" * 32])
        self.event = self.store.append("work", wait_body(rev=2), WORKER, id=WAIT, refs=[PREDECESSOR])

    def seed_ack(self):
        source = self.store.append(QUEUE, actor="host", **build(event=self.event))
        binding = Source(QUEUE, source["id"], digest(canonical(source["body"])),
                         digest(canonical(source["refs"])), ACK_QUEUE)
        token = binding.token("worker")
        self.assertTrue(binding.append(self.store, "worker", token))
        return source, self.store.message(token[:32], "host")

    def test_queue_schema_and_grants(self):
        queue = self.queues[QUEUE]
        self.assertEqual((queue.write, queue.read, queue.wake),
                         (("host",), (WORKER, "host", "operator"), (WORKER,)))
        self.assertEqual((queue.retain_days, queue.remove, queue.replace), (0, ("host", "operator"), ()))
        self.assertTrue(queue.removal_binding)
        self.assertEqual(queue.query_indexes, ("kind", "wait_event", "work_item"))
        self.assertEqual(queue.fields.keys(), build()["body"].keys())
        self.assertTrue(all(field.required for field in queue.fields.values()))
        self.assertEqual(queue.fields["kind"].values, ("ci", "publication_recorded", "proposal_merged"))
        self.assertEqual({k: field.type for k, field in queue.fields.items()}, {
            "kind": "string", "work_item": "string", "wait_event": "id", "wait_rev": "integer",
            "holder": "principal", "wait_digest": "digest", "source_digest": "digest",
            "observed_at": "instant", "detail": "string",
        })
        self.assertEqual((queue.fields["work_item"].max, queue.fields["detail"].max), (35, MAX_DETAIL))
        self.assertEqual((queue.fields["wait_rev"].min, queue.fields["wait_rev"].max), (1, 256))
        self.assertEqual(queue.ack_queue, ACK_QUEUE)
        ack = self.queues[queue.ack_queue]
        self.assertEqual((ack.wake, ack.retain_days, ack.query_indexes), ((), 0, ("ack_token", "source_id")))
        self.assertEqual((ack.write, ack.read, ack.remove, ack.replace),
                         (("host",), ("host", "operator"), ("host", "operator"), ()))
        self.assertTrue(all(field.required for field in ack.fields.values()))
        self.assertEqual({k: field.type for k, field in ack.fields.items()}, {
            "source_queue": "string", "source_id": "id", "source_digest": "digest",
            "source_refs_digest": "digest", "ack_token": "digest", "principal": "principal",
        })

    def test_host_append_wakes_worker_and_only_exact_retry_succeeds(self):
        root, store, event = self.root, self.store, self.event
        work = store.read("work", "host", cursor=0)["messages"]
        result = build(event=event)
        for actor in (WORKER, "operator"):
            with self.subTest(actor=actor), self.assertRaises(Denied):
                store.append(QUEUE, actor=actor, **result)
        wake = root / "wake" / "worker"
        self.assertFalse(wake.exists())
        first = store.append(QUEUE, actor="host", **result)
        self.assertTrue(wake.is_file())
        with self.assertRaises(Denied):
            store.read(QUEUE, "role:other")
        for scope in ("kind", "work_item", "wait_event"):
            page = query_queue(store, QUEUE, WORKER, query={
                "scope": {"field": f"body.{scope}", "value": result["body"][scope]},
                "select": ["id"], "limit": 1,
            })
            self.assertEqual(page["rows"], [{"id": first["id"]}])
        self.assertEqual(store.read(QUEUE, WORKER, unit="example-read")["messages"], [first])
        # Operator read access enables the non-consuming inspection; ordinary reads
        # still record delivery; host remains the only appender, and the diagnostic
        # does not use the separate existing operator removal grant.
        self.assertEqual(store.read(QUEUE, "operator", cursor=0, unit="operator-test-read")["messages"], [first])
        self.assertTrue(store.delivered(QUEUE, first["seq"], "operator"))
        for actor in (WORKER, "operator"):
            with self.subTest(actor=actor), self.assertRaises(Denied):
                store.append(QUEUE, actor=actor, **{**result, "body": {**result["body"], "detail": '{"other": true}\n'}})
        self.assertEqual(validate_result(first, event, holder=WORKER), {"publication_id": PUBLICATION})
        self.assertEqual(store.message(WAIT, WORKER), event)
        wake.unlink()

        self.assertEqual(store.append(QUEUE, actor="host", **build(event=event)), first)
        changed = build(event=event, observed_at="2026-01-02T00:00:00+00:00")
        self.assertEqual(changed["id"], first["id"])
        for retry in (changed, {**result, "refs": [PREDECESSOR]}):
            with self.assertRaises(Denied):
                store.append(QUEUE, actor="host", **retry)
        self.assertFalse(wake.exists())
        self.assertEqual(store.read(QUEUE, WORKER)["messages"], [])
        self.assertEqual(store.read(QUEUE, WORKER, cursor=0)["messages"], [first])
        with self.assertRaises(Denied):
            store.remove(first["id"], WORKER)
        self.assertEqual(store.read("work", "host", cursor=0)["messages"], work)
        self.assertEqual(store.read(ACK_QUEUE, "host", cursor=0)["messages"], [])

    def query(self, args):
        return query_queue(self.store, args["queue"], WORKER, query=args["query"], cursor=args.get("cursor"))

    def delivery_reader(self):
        handoffs = UnitHandoffs()
        context = SimpleNamespace(run_dir=Path("unit"), config=SimpleNamespace(queues=self.queues), role=SimpleNamespace(name="worker"))

        def read(identifier):
            message = self.store.message(identifier, WORKER, unit="replay-results")
            handoffs.handoff(handoffs.result(context, "message_read", message))
            return message

        return Mock(side_effect=read), handoffs

    @patch("examples.development.work_wait_results._PAGE_SIZE", 1)
    def test_replays_exact_deliveries_after_exhaustion_without_changing_work(self):
        before = self.view.project_thread(self.query, ITEM, self.work_schema)
        event, _ = before["events"][-1]
        self.assertEqual((event["id"], before["item"]["status"]), (WAIT, "blocked"))
        details = {"publication_recorded": {"publication_id": PUBLICATION},
                   "ci": {"sha": SHA, "trust": "external-untrusted"}}
        live = [self.store.append(QUEUE, actor="host", **build(kind, event, detail))
                for kind, detail in details.items()]
        retired = self.store.append(QUEUE, actor="host", **build(event=event, detail={"retired": True}))
        self.store.remove(retired["id"], "operator")
        read, handoffs = self.delivery_reader()
        pages = []

        def query(args):
            self.assertEqual(args["queue"], QUEUE)
            self.assertEqual(args["query"]["scope"], {"field": "body.wait_event", "value": WAIT})
            self.assertEqual(args["query"]["where"], {"op": "eq", "field": "removed", "value": False})
            self.assertEqual(args.get("cursor"), pages[-1]["next"] if pages else None)
            read.assert_not_called()
            page = self.query(args)
            pages.append(page)
            for row in live:
                self.assertFalse(self.store.delivered(QUEUE, row["seq"], WORKER))
            return page

        results = read_current_results(query, read, event, holder=before["item"]["holder"])
        self.assertEqual([page["pending"] for page in pages], [True, False])
        self.assertEqual([row["id"] for page in pages for row in page["rows"]],
                         [row["id"] for row in reversed(live)])
        self.assertTrue(all(row["removed"] is False for page in pages for row in page["rows"]))
        self.assertEqual(read.call_args_list, [call(row["id"]) for row in reversed(live)])
        for (message, detail), row in zip(results, reversed(live), strict=True):
            binding = Source(QUEUE, row["id"], digest(canonical(row["body"])),
                             digest(canonical(row["refs"])), ACK_QUEUE)
            self.assertRegex(message.pop("ack_handle"), r"^[0-9a-f]{16}$")
            self.assertEqual(message, {**row, "ack_token": binding.token("worker")})
            self.assertIn(message["ack_token"], handoffs.delivered)
            self.assertTrue(self.store.delivered(QUEUE, row["seq"], WORKER))
            self.assertEqual(detail, details[row["body"]["kind"]])
        self.assertEqual(self.view.project_thread(self.query, ITEM, self.work_schema), before)
        self.assertEqual(self.store.read(ACK_QUEUE, "host", cursor=0)["messages"], [])

    def test_retired_results_do_not_consume_the_current_wait_page_bound(self):
        event = self.event
        for index in range(257):
            retired = self.store.append(QUEUE, actor="host",
                                       **build(event=event, detail={"retired": index}))
            self.store.remove(retired["id"], "host")
        current = self.store.append(QUEUE, actor="host",
                                    **build("ci", event, {"current": True}))
        read, _ = self.delivery_reader()
        results = read_current_results(self.query, read, event, holder=WORKER)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0][0]["id"], current["id"])
        self.assertEqual(results[0][1], {"current": True})
        self.assertEqual(read.call_args_list, [call(current["id"])])

    @patch("examples.development.work_wait_results._PAGE_SIZE", 1)
    def test_rejects_bounded_incomplete_or_inconsistent_pages_before_delivery(self):
        for kind in ("publication_recorded", "ci"):
            self.store.append(QUEUE, actor="host", **build(kind, self.event))
        read, _ = self.delivery_reader()
        query = Mock(side_effect=self.query)
        with patch("examples.development.work_wait_results._MAX_PAGES", 1):
            with self.assertRaisesRegex(ValueError, "exceeds 1 pages"):
                read_current_results(query, read, self.event, holder=WORKER)
        query.assert_called_once()
        for changes in ({"view_at": STAMP}, {"pending": True}, {"more": True}, {"rows": []},
                        {"rows": [{"removed": True}]}, {"repeat_cursor": True}, {"repeat_row": True}):
            def changed_query(args):
                page = self.query(args)
                if "cursor" not in args:
                    first.update(page)
                    return page
                if "repeat_cursor" in changes:
                    return {**page, "next": first["next"], "pending": True, "more": None, "count": None}
                if "repeat_row" in changes:
                    return {**page, "rows": first["rows"]}
                return {**page, **changes}

            first = {}
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                read_current_results(changed_query, read, self.event, holder=WORKER)
        read.assert_not_called()

    def test_replays_only_the_selected_current_wait_and_holder(self):
        self.store.append(QUEUE, actor="host", **build(event=self.event))
        transition = self.store.append("work", {"kind": "transition", **UNBOUND_DELIVERY, "item": ITEM, "rev": 3, "status": "doing",
                                                "title": "Example", "holder": WORKER}, WORKER, refs=[WAIT])
        current = self.store.append("work", {**wait_body("ci", rev=3), "status": "doing"}, WORKER,
                                    refs=[transition["id"]])
        thread = self.view.project_thread(self.query, ITEM, self.work_schema)
        event, _ = thread["events"][-1]
        holder = thread["item"]["holder"]
        self.assertEqual(event["id"], current["id"])
        read, _ = self.delivery_reader()
        self.assertEqual(read_current_results(self.query, read, event, holder=holder), [])
        with self.assertRaises(ValueError):
            read_current_results(self.query, read, event, holder="role:other")
        with self.assertRaises(ValueError):
            read_current_results(self.query, read, {**event, "body": {**event["body"], "status": "done"}},
                                 holder=holder)
        read.assert_not_called()

        def wrong_scope(args):
            query = {**args["query"], "scope": {"field": "body.wait_event", "value": WAIT}}
            return self.query({**args, "query": query})

        with self.assertRaisesRegex(ValueError, "outside the exact wait event scope"):
            read_current_results(wrong_scope, read, event, holder=holder)
        read.assert_not_called()
        fresh = self.store.append(QUEUE, actor="host", **build(event=event))
        self.assertEqual([msg["id"] for msg, _ in read_current_results(self.query, read, event, holder=holder)],
                         [fresh["id"]])

    @patch("examples.development.work_wait_results._PAGE_SIZE", 1)
    def test_rejects_malformed_and_duplicate_live_results(self):
        read, _ = self.delivery_reader()
        for changes in ({"kind": "proposal_merged"}, {"wait_rev": 1}, {"holder": "role:other"},
                        {"source_digest": "0" * 64}):
            result = build(event=self.event, detail=changes)
            result["body"].update(changes)
            row = self.store.append(QUEUE, actor="host", **result)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                read_current_results(self.query, read, self.event, holder=WORKER)
            self.store.remove(row["id"], "host")
        for detail in ({"a": 1}, {"a": 2}):
            self.store.append(QUEUE, actor="host", **build(event=self.event, detail=detail))
        with self.assertRaisesRegex(ValueError, "duplicate live wait result kind: ci"):
            read_current_results(self.query, read, self.event, holder=WORKER)
        read.assert_not_called()

    def test_requires_exact_available_point_read_with_delivery_token(self):
        row = self.store.append(QUEUE, actor="host", **build(event=self.event))
        read, _ = self.delivery_reader()
        delivered = read(row["id"])
        for changed in (None, row, {**delivered, "ack_token": "bad"},
                        {**delivered, "seq": delivered["seq"] + 1},
                        {**delivered, "queue": "work"}, {**delivered, "id": WAIT},
                        {**delivered, "author": WORKER}, {**delivered, "refs": []},
                        {**delivered, "body": {**row["body"], "observed_at": "2026-01-02T00:00:00+00:00"}}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                read_current_results(self.query, lambda _: changed, self.event, holder=WORKER)

        def removed_after_query(identifier):
            self.store.remove(identifier, "host")
            return read(identifier)

        with self.assertRaisesRegex(ValueError, "exact wait result delivery is unavailable"):
            read_current_results(self.query, removed_after_query, self.event, holder=WORKER)
        pending = self.store.append(QUEUE, actor="host", deliver_at="2999-01-01T00:00:00+00:00",
                                    **build(event=self.event, detail={"later": True}))
        read.reset_mock()
        with self.assertRaisesRegex(ValueError, "unavailable live wait result query row"):
            read_current_results(self.query, read, self.event, holder=WORKER)
        read.assert_not_called()
        self.assertFalse(self.store.delivered(QUEUE, pending["seq"], WORKER))

    def test_ack_queue_enforces_host_write_and_refs_digest_schema(self):
        source, ack = self.seed_ack()
        body = ack["body"]
        for actor in (WORKER, "role:other", "operator"):
            with self.subTest(actor=actor), self.assertRaises(Denied):
                self.store.append(ACK_QUEUE, body, actor, refs=ack["refs"])
        for changed in ({k: v for k, v in body.items() if k != "source_refs_digest"},
                        {**body, "source_refs_digest": "not a digest"}):
            with self.subTest(changed=changed), self.assertRaises(Denied):
                self.store.append(ACK_QUEUE, changed, "host", refs=ack["refs"])
        for operation in (self.store.message, self.store.remove):
            with self.assertRaises(Denied):
                operation(ack["id"], WORKER)
        self.assertEqual(self.store.message(ack["id"], "operator"), ack)
        wake = self.root / "wake" / "worker"
        wake.unlink()
        self.assertEqual(self.store.append(ACK_QUEUE, body, "host", id=ack["id"], refs=[source["id"]]), ack)
        self.assertFalse(wake.exists())

    def test_process_exact_ack_without_touching_work(self):
        source, ack = self.seed_ack()
        work = self.store.read("work", "host", cursor=0)["messages"]
        lookup = Mock(return_value=self.event)
        with (patch.object(self.store, "message", wraps=self.store.message) as read,
              patch.object(self.store, "remove", wraps=self.store.remove) as remove):
            self.assertEqual(process_ack(self.store, ack["id"], wait_event_lookup=lookup), "removed")
        lookup.assert_called_once_with(WAIT)
        self.assertEqual(read.call_args_list, [call(ack["id"], "host"), call(source["id"], "host")])
        self.assertEqual(remove.call_args_list, [call(source["id"], "host"), call(ack["id"], "host")])
        self.assertEqual(self.store.read("work", "host", cursor=0)["messages"], work)

    def test_ack_retires_result_body_and_live_index_while_work_ref_pins_tombstone(self):
        source, ack = self.seed_ack()
        detail = {"publication_id": PUBLICATION}
        evidence = {"result_id": source["id"], "observed_at": source["body"]["observed_at"],
                    "detail": detail}
        wait = loads_finite(self.event["body"]["body"])
        proof = canonical({"wait_rev": self.event["body"]["rev"],
                           "wait_digest": digest(canonical(wait)), "evidence": evidence})
        resolution = self.store.append("work", {
            "kind": "transition", **UNBOUND_DELIVERY, "item": ITEM, "title": "Example", "status": "open",
            "rev": 3, "holder": WORKER, "reason": self.view.WAIT_RESOLUTION_REASON,
            "proof": digest(proof), "proof_bundle": proof.decode("utf-8"),
        }, WORKER, refs=[WAIT, source["id"]])

        self.assertEqual(process_ack(self.store, ack["id"], wait_event_lookup=lambda _: self.event), "removed")
        tombstone = self.store.message(source["id"], "host")
        self.assertNotIn("body", tombstone)
        self.assertEqual(tombstone["removed"]["binding"], {
            "author": "host", "body_digest": digest(canonical(source["body"])),
            "refs_digest": digest(canonical(source["refs"])), "deliver_at": None,
        })
        read = Mock()
        self.assertEqual(read_current_results(self.query, read, self.event, holder=WORKER), [])
        read.assert_not_called()
        self.assertEqual([row["id"] for row in self.store.refs(source["id"], "to", "host")["messages"]],
                         [resolution["id"]])

        self.store.remove(resolution["id"], "host")
        self.assertEqual(self.store.refs(source["id"], "to", "host")["messages"], [])
        # The compact tombstone remains only for the result's immutable ref to
        # its wait event; no result body or live result-index row survives.
        self.assertEqual(self.store.message(source["id"], "host"), tombstone)

    def test_work_ref_removal_before_ack_still_retires_result(self):
        source = self.store.append(QUEUE, actor="host", **build(event=self.event))
        evidence = {"result_id": source["id"], "observed_at": source["body"]["observed_at"],
                    "detail": {"publication_id": PUBLICATION}}
        wait = loads_finite(self.event["body"]["body"])
        proof = canonical({"wait_rev": self.event["body"]["rev"],
                           "wait_digest": digest(canonical(wait)), "evidence": evidence})
        resolution = self.store.append("work", {
            "kind": "transition", **UNBOUND_DELIVERY, "item": ITEM, "title": "Example", "status": "open",
            "rev": 3, "holder": WORKER, "reason": self.view.WAIT_RESOLUTION_REASON,
            "proof": digest(proof), "proof_bundle": proof.decode("utf-8"),
        }, WORKER, refs=[WAIT, source["id"]])

        # The work proof goes away before worker acknowledgement is appended.
        self.store.remove(resolution["id"], "host")
        self.assertEqual(self.store.refs(source["id"], "to", "host")["messages"], [])
        self.assertIn("body", self.store.message(source["id"], "host"))
        binding = Source(QUEUE, source["id"], digest(canonical(source["body"])),
                         digest(canonical(source["refs"])), ACK_QUEUE)
        token = binding.token("worker")
        self.assertTrue(binding.append(self.store, "worker", token))
        self.assertEqual(process_ack(self.store, token[:32], wait_event_lookup=lambda _: self.event), "removed")

        tombstone = self.store.message(source["id"], "host")
        self.assertNotIn("body", tombstone)
        self.assertEqual(tombstone["removed"]["binding"], {
            "author": "host", "body_digest": binding.body_digest, "refs_digest": binding.refs_digest,
            "deliver_at": None,
        })
        read = Mock()
        self.assertEqual(read_current_results(self.query, read, self.event, holder=WORKER), [])
        read.assert_not_called()
        self.assertEqual(self.store.refs(source["id"], "to", "host")["messages"], [])

    def test_refuses_forged_ack_envelope_and_altered_bindings(self):
        source, ack = self.seed_ack()
        body = ack["body"]
        forged = [(ack["id"], {**ack, **change}) for change in (
            {"queue": QUEUE}, {"author": WORKER}, {"id": WAIT}, {"seq": True}, {"at": "invalid"},
            {"deliver_at": STAMP}, {"replaced_by": WAIT}, {"refs": []}, {"refs": [source["id"], WAIT]},
        )]
        forged += [(ack["id"], {**ack, "body": {**body, **change}}) for change in (
            {"source_queue": "work"}, {"source_id": WAIT}, {"source_refs_digest": None},
            {"ack_token": "c" * 64}, {"extra": True},
        )]
        forged.append((WAIT, {**ack, "id": WAIT}))  # asked-for id is not the deterministic id
        # Even self-consistent tokens cannot authorize mismatched digests or a different holder.
        for change in ({"source_digest": "c" * 64}, {"source_refs_digest": "c" * 64},
                       {"principal": "role:other"}, {"source_id": WAIT}):
            changed = {**body, **change}
            binding = Source(QUEUE, changed["source_id"], changed["source_digest"],
                             changed["source_refs_digest"], ACK_QUEUE)
            changed["ack_token"] = binding.token(changed["principal"].removeprefix("role:"))
            ack_id = changed["ack_token"][:32]
            forged.append((ack_id, {**ack, "id": ack_id, "body": changed, "refs": [changed["source_id"]]}))
        for ack_id, row in forged:
            # Inject bad reads that the ACL/schema would not let a role write.
            target = self.event if row["refs"] == [WAIT] else source
            with (self.subTest(row=row), patch.object(self.store, "message", side_effect=[row, target]),
                  patch.object(self.store, "remove") as remove):
                lookup = Mock(return_value=self.event)
                with self.assertRaises(ValueError):
                    process_ack(self.store, ack_id, wait_event_lookup=lookup)
                lookup.assert_not_called()
                remove.assert_not_called()

    def test_refuses_unavailable_source_or_inexact_replay(self):
        source, ack = self.seed_ack()
        for bad_source, error in ((Denied("source unavailable"), Denied),
                                  ({**source, "removed": {}}, ValueError)):
            lookup = Mock()
            with (patch.object(self.store, "message", side_effect=[ack, bad_source]),
                  self.assertRaises(error)):
                process_ack(self.store, ack["id"], wait_event_lookup=lookup)
            lookup.assert_not_called()
        for replayed in (None, {**self.event, "id": PREDECESSOR},
                         {**self.event, "body": {**self.event["body"], "holder": "role:other"}}):
            with self.subTest(replayed=replayed), self.assertRaises(ValueError):
                process_ack(self.store, ack["id"], wait_event_lookup=lambda _: replayed)
        self.assertEqual(self.store.message(source["id"], "host"), source)
        self.assertEqual(self.store.message(ack["id"], "host"), ack)

    def test_recovers_after_durable_source_removal(self):
        source, ack = self.seed_ack()
        remove = self.store.remove

        def interrupt(message_id, actor, **guard):
            if message_id == ack["id"]:
                raise RuntimeError("interrupted before ack removal")
            return remove(message_id, actor, **guard)

        with (patch.object(self.store, "remove", side_effect=interrupt),
              self.assertRaisesRegex(RuntimeError, "interrupted")):
            process_ack(self.store, ack["id"], wait_event_lookup=lambda _: self.event)
        restarted = QueueStore(self.root, self.queues)
        self.assertEqual(restarted.message(ack["id"], "host"), ack)
        tombstone = restarted.message(source["id"], "host")
        removal = tombstone["removed"]
        binding = removal["binding"]
        lookup = Mock(side_effect=AssertionError("recovery must not require the wait event"))
        forged = {**ack, "body": {**ack["body"], "source_refs_digest": "0" * 64}}
        with (patch.object(restarted, "message", return_value=forged),
              self.assertRaisesRegex(ValueError, "id or token")):
            process_ack(restarted, ack["id"], wait_event_lookup=lookup)
        for removed in (
            {key: value for key, value in removal.items() if key != "binding"},
            {**removal, "binding": {**binding, "author": WORKER}},
            {**removal, "binding": {**binding, "body_digest": "0" * 64}},
            {**removal, "binding": {**binding, "refs_digest": "0" * 64}},
        ):
            wrong_source = {**tombstone, "removed": removed}
            with (self.subTest(removed=removed), patch.object(restarted, "message", side_effect=[ack, wrong_source]),
                  patch.object(restarted, "remove") as remove_wrong,
                  self.assertRaisesRegex(ValueError, "binding|tombstone")):
                process_ack(restarted, ack["id"], wait_event_lookup=lookup)
            remove_wrong.assert_not_called()
        with patch.object(restarted, "remove", wraps=restarted.remove) as remove_after_restart:
            self.assertEqual(process_ack(restarted, ack["id"], wait_event_lookup=lookup), "recovered")
            remove_after_restart.assert_called_once_with(ack["id"], "host")
        with self.assertRaises(ValueError):
            process_ack(restarted, ack["id"], wait_event_lookup=lookup)
        lookup.assert_not_called()
