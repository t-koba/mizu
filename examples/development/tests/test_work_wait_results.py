"""The example receipt result contract and its declared queue."""
import hashlib
from pathlib import Path
import tempfile
import tomllib
import unittest

from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu.kernel import QueueStore, parse_queues
from mizu.kernel.queue_query import query_queue

from examples.development.work_wait_results import MAX_DETAIL, QUEUE, build_result, validate_result

WORKER = "role:worker"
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
        path = Path(__file__).resolve().parents[1] / "queues.toml"
        cls.queues = parse_queues(tomllib.loads(path.read_text(encoding="utf-8"))["queues"])

    def test_queue_schema_and_grants(self):
        queue = self.queues[QUEUE]
        self.assertEqual((queue.write, queue.read, queue.wake), (("host",), (WORKER, "host"), (WORKER,)))
        self.assertEqual((queue.retain_days, queue.remove, queue.replace), (0, ("host", "operator"), ()))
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
        self.assertEqual(queue.ack_queue, "work_wait_result_acks")
        ack = self.queues[queue.ack_queue]
        self.assertEqual((ack.wake, ack.retain_days, ack.query_indexes), ((), 0, ("ack_token", "source_id")))
        self.assertEqual((ack.write, ack.read, ack.remove, ack.replace),
                         (("host",), ("host", "operator"), ("host", "operator"), ()))
        self.assertEqual(ack.fields["principal"].type, "principal")
        self.assertTrue(ack.fields["principal"].required)

    def test_host_append_wakes_worker_and_only_exact_retry_succeeds(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            store = QueueStore(root, self.queues)
            store.append("work", {"kind": "item", "item": ITEM, "rev": 1, "title": "Example",
                                  "status": "open"}, WORKER, id="0" * 32)
            store.append("work", {"kind": "transition", "item": ITEM, "rev": 2, "title": "Example",
                                  "status": "blocked", "holder": WORKER}, WORKER,
                         id=PREDECESSOR, refs=["0" * 32])
            event = store.append("work", wait_body(rev=2), WORKER, id=WAIT, refs=[PREDECESSOR])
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
            with self.assertRaises(Denied):
                store.read(QUEUE, "operator")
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
            ack_queue = self.queues[QUEUE].ack_queue
            self.assertEqual(store.message(first["id"], "host"), first)
            self.assertEqual(store.read(ack_queue, "host", cursor=0)["messages"], [])
            # Delivery alone is not ack, and roles cannot forge the host-write-only ack.
            body = {"source_queue": QUEUE, "source_id": first["id"],
                    "source_digest": digest(canonical(first["body"])), "ack_token": "c" * 64,
                    "principal": WORKER}
            for actor in (WORKER, "role:other", "operator"):
                with self.subTest(actor=actor):
                    with self.assertRaises(Denied):
                        store.append(ack_queue, body, actor, refs=[first["id"]])
            receipt = store.append(ack_queue, body, "host", refs=[first["id"]])
            self.assertEqual(receipt["author"], "host")
            self.assertEqual(receipt["body"]["principal"], WORKER)
            self.assertFalse(wake.exists())
            for actor in ("host", "operator"):
                self.assertEqual(store.message(receipt["id"], actor), receipt)
            # Exact retry by the host reuses the same id; roles still cannot append.
            self.assertEqual(store.append(ack_queue, body, "host", id=receipt["id"],
                                          refs=[first["id"]])["id"], receipt["id"])
            for actor in (WORKER, "operator"):
                with self.assertRaises(Denied):
                    store.append(ack_queue, body, actor)
            with self.assertRaises(Denied):
                store.message(receipt["id"], WORKER)
            with self.assertRaises(Denied):
                store.remove(receipt["id"], WORKER)
            store.remove(first["id"], "operator")
            store.remove(receipt["id"], "host")
            self.assertEqual(store.read(QUEUE, WORKER)["messages"], [])
