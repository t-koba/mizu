"""Cross-run fetch/probe receipt replay: exact address, policy-gated, fail-closed."""
import dataclasses
import shutil
import unittest

from support import Fixture
from mizu.errors import Denied
from mizu.fs import digest
from mizu.protocol import DEFINITIONS, validate
from mizu.web import Web

FETCH_RAW = b"hello from another run"
FETCH_RESULT = {"url": "https://example.org/document", "final_url": "https://example.org/document",
                "content_type": "text/plain", "text": FETCH_RAW.decode(),
                "sha256": digest(FETCH_RAW), "trust": "external-untrusted"}
PROBE_RESULT = {"url": "https://probe.example/status", "method": "GET", "status": 200,
                "headers": [], "media": "text/plain", "text": "ok",
                "trust": "external-untrusted"}


class WebFetchSourcesTests(Fixture):
    def producer(self, role_name="worker"):
        context = self.context(role_name)
        web = Web(context.config.web, context.config.data / "web-cache",
                  context.run_dir / "sources", role_name, run=context.run_dir.name)
        return context, web

    def consumer(self, role_name="searcher", mode="own"):
        context = self.context(role_name)
        context.role = dataclasses.replace(context.role, fetch_receipt_sources=mode)
        return context

    def test_own_by_default_denies_exact_other_run_address(self):
        producer_ctx, producer_web = self.producer()
        fetch_record = producer_web.retain("fetch", dict(FETCH_RESULT), FETCH_RAW)
        probe_record = producer_web.retain("probe", dict(PROBE_RESULT))
        run = producer_ctx.run_dir.name
        consumer = self.consumer()
        for kind, record in (("fetch", fetch_record), ("probe", probe_record)):
            with self.subTest(kind=kind):
                # The policy gate sits on the replay entry: an exact cross-run
                # address is still refused under the default own policy.
                with self.assertRaises(Denied):
                    if kind == "fetch":
                        consumer._op_fetch({"receipt_id": record["receipt_id"], "run": run})
                    else:
                        consumer._op_probe({"receipt_id": record["receipt_id"], "run": run})
                # Own addressing misses too: the receipt lives in the other run.
                with self.assertRaises(Denied):
                    consumer.web.replay(record["receipt_id"], kind)

    def test_any_permits_same_project_other_role_with_metadata(self):
        producer_ctx, producer_web = self.producer()
        fetch_record = producer_web.retain("fetch", dict(FETCH_RESULT), FETCH_RAW)
        probe_record = producer_web.retain("probe", dict(PROBE_RESULT))
        run = producer_ctx.run_dir.name
        consumer = self.consumer(mode="any")
        replayed_fetch = consumer._op_fetch({"receipt_id": fetch_record["receipt_id"], "run": run})
        self.assertEqual(replayed_fetch["text"], FETCH_RESULT["text"])
        self.assertEqual(replayed_fetch["producer_role"], "worker")
        self.assertEqual(replayed_fetch["producer_run"], run)
        self.assertEqual(replayed_fetch["trust"], "external-untrusted")
        replayed_probe = consumer._op_probe({"receipt_id": probe_record["receipt_id"], "run": run})
        self.assertEqual(replayed_probe["text"], PROBE_RESULT["text"])
        self.assertEqual(replayed_probe["producer_role"], "worker")
        self.assertEqual(replayed_probe["producer_run"], run)

    def test_explicit_own_run_address_stays_own(self):
        context = self.context("worker")
        web = Web(context.config.web, context.config.data / "web-cache",
                  context.run_dir / "sources", "worker", run=context.run_dir.name)
        record = web.retain("probe", dict(PROBE_RESULT))
        # The default own policy still replays the caller's own run explicitly addressed.
        replayed = context._op_probe({"receipt_id": record["receipt_id"], "run": context.run_dir.name})
        self.assertEqual(replayed["text"], PROBE_RESULT["text"])

    def test_stamped_run_mismatch_is_denied(self):
        producer_ctx, producer_web = self.producer()
        record = producer_web.retain("probe", dict(PROBE_RESULT))
        other = self.context("searcher")
        consumer = self.consumer(mode="any")
        with self.assertRaises(Denied):
            consumer._op_probe({"receipt_id": record["receipt_id"], "run": other.run_dir.name})

    def test_transplanted_record_is_denied(self):
        producer_ctx, producer_web = self.producer()
        record = producer_web.retain("fetch", dict(FETCH_RESULT), FETCH_RAW)
        other = self.context("searcher")
        transplanted = other.run_dir / "sources" / record["receipt_id"]
        shutil.copytree(producer_ctx.run_dir / "sources" / record["receipt_id"], transplanted)
        consumer = self.consumer(mode="any")
        with self.assertRaises(Denied):
            consumer._op_fetch({"receipt_id": record["receipt_id"], "run": other.run_dir.name})

    def test_unknown_producer_is_denied(self):
        ghost_ctx = self.context("worker")
        ghost_web = Web(ghost_ctx.config.web, ghost_ctx.config.data / "web-cache",
                        ghost_ctx.run_dir / "sources", "ghost", run=ghost_ctx.run_dir.name)
        record = ghost_web.retain("probe", dict(PROBE_RESULT))
        consumer = self.consumer(mode="any")
        with self.assertRaisesRegex(Denied, "not a configured project role"):
            consumer._op_probe({"receipt_id": record["receipt_id"], "run": ghost_ctx.run_dir.name})

    def test_unconfigured_project_role_is_denied(self):
        producer_ctx, producer_web = self.producer(role_name="reviewer")
        record = producer_web.retain("probe", dict(PROBE_RESULT))
        consumer = self.consumer(mode="any")
        consumer.project.roles = tuple(role for role in consumer.project.roles if role != "reviewer")
        with self.assertRaises(Denied):
            consumer._op_probe({"receipt_id": record["receipt_id"], "run": producer_ctx.run_dir.name})

    def test_foreign_project_run_dir_is_denied(self):
        producer_ctx, producer_web = self.producer()
        record = producer_web.retain("fetch", dict(FETCH_RESULT), FETCH_RAW)
        elsewhere = self.root / "elsewhere"
        target = elsewhere / "runs" / producer_ctx.run_dir.name / "sources"
        shutil.copytree(producer_ctx.run_dir / "sources", target)
        consumer = self.consumer(mode="any")
        with self.assertRaises(Denied):
            consumer.web.replay_foreign(elsewhere, producer_ctx.run_dir.name,
                                        record["receipt_id"], "fetch")

    def test_unreadable_and_malformed_locators_fail_closed(self):
        producer_ctx, producer_web = self.producer()
        record = producer_web.retain("probe", dict(PROBE_RESULT))
        run, identity = producer_ctx.run_dir.name, record["receipt_id"]
        receipt = producer_ctx.run_dir / "sources" / identity / "receipt.json"
        consumer = self.consumer(mode="any")
        malformed = receipt.with_name("receipt.json.malformed")
        receipt.rename(malformed)
        try:
            receipt.mkdir()
            with self.assertRaises(Denied):
                consumer._op_probe({"receipt_id": identity, "run": run})
        finally:
            receipt.rmdir()
            malformed.rename(receipt)
        for bad_run in ("../escape", "short", "Z" * 32, "", 32):
            with self.subTest(bad_run=bad_run), self.assertRaises(Denied):
                consumer.web.replay_foreign(self.project.root, bad_run, identity, "probe")
        for bad_identity in ("short", "z" * 64, ""):
            with self.subTest(bad_identity=bad_identity), self.assertRaises(Denied):
                consumer.web.replay_foreign(self.project.root, run, bad_identity, "probe")

    def test_preexisting_receipt_without_stamp_is_denied(self):
        from mizu.fs import canonical, write_json
        producer_ctx, producer_web = self.producer()
        receipts = producer_ctx.run_dir / "sources"
        scope = producer_web._scope()
        run = producer_ctx.run_dir.name
        # The single current form requires a stamp at retain time.
        legacy_web = Web(producer_ctx.config.web, producer_ctx.config.data / "web-cache", receipts)
        with self.assertRaisesRegex(Denied, "no valid producer stamp"):
            legacy_web.retain("probe", dict(PROBE_RESULT))
        # Hand-built stamp-free and malformed records are denied own and foreign alike.
        base_result = dict(PROBE_RESULT)
        variants = {
            "missing": {},
            "empty-role": {"producer": {"role": "", "run": run}},
            "malformed-run": {"producer": {"role": "worker", "run": "short"}},
            "mismatched-run": {"producer": {"role": "worker", "run": "a" * 32}},
        }
        consumer = self.consumer(mode="any")
        for label, extra in variants.items():
            with self.subTest(variant=label):
                record = {"kind": "probe", "scope": scope, "result": dict(base_result), **extra}
                # Mismatched-run uses a well-formed but foreign run id.
                if label == "mismatched-run":
                    assert record["producer"]["run"] != run
                identity = digest(canonical(record))
                write_json(receipts / identity / "receipt.json", record)
                with self.assertRaisesRegex(Denied, "no valid producer stamp"):
                    producer_web.replay(identity, "probe")
                with self.assertRaises(Denied):
                    consumer._op_probe({"receipt_id": identity, "run": run})
        # Search records share the same stamped form.
        search_record = {"kind": "search", "scope": scope, "result": {"results": []}}
        search_id = digest(canonical(search_record))
        write_json(receipts / f"search-{search_id}.json", search_record)
        with self.assertRaisesRegex(Denied, "no valid producer stamp"):
            producer_web.replay(search_id, "search")

    def test_run_qualifies_replay_only(self):
        producer_ctx, producer_web = self.producer()
        record = producer_web.retain("probe", dict(PROBE_RESULT))
        consumer = self.consumer(mode="any")
        with self.assertRaisesRegex(Denied, "not a new request"):
            consumer._op_probe({"url": PROBE_RESULT["url"], "method": "GET",
                                "run": producer_ctx.run_dir.name})
        with self.assertRaises(Denied):
            consumer._op_fetch({"url": FETCH_RESULT["url"], "run": producer_ctx.run_dir.name})
        self.assertNotIn("run", record)

    def test_run_schema_bounds(self):
        run, identity = "a" * 32, "b" * 64
        validate({"receipt_id": identity, "run": run}, DEFINITIONS["fetch"][1])
        validate({"receipt_id": identity, "run": run}, DEFINITIONS["probe"][1])
        with self.assertRaises(Denied):
            validate({"receipt_id": identity, "run": "c" * 33}, DEFINITIONS["fetch"][1])


if __name__ == "__main__":
    unittest.main()
