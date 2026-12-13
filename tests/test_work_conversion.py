"""Stage-3 first slice: operator-run work-item conversion as userland example.

The procedure appends declared queue messages through the public CLI. These
tests use the real store and CLI; the dedicated work-item store stays
authoritative and is never written by the conversion.
"""
import contextlib
import copy
import dataclasses
import hashlib
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

import support  # noqa: F401  (puts src on the path)
from support import Fixture, bind_delivery, capture_main, write_fixture_json
from mizu import acceptance
from mizu.cli import main as cli_main
from mizu.config import load
from mizu.fs import canonical
from mizu.kernel.queues import QueueStore
from mizu.project import Project
from mizu.work_items import MAX_REVISIONS

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "examples" / "development" / "convert_work.py"
VIEW_SCRIPT = ROOT / "examples" / "development" / "work_view.py"
GATE_SCRIPT = ROOT / "examples" / "development" / "verify_work_conversion.py"
SCHEMA = tomllib.loads(
    (ROOT / "examples" / "development" / "queues.toml").read_text(encoding="utf-8")
)["queues"]["work"]["schema"]
MESSAGE_ID = re.compile(r"[0-9a-f]{32}\Z")

with patch("sys.path", [str(GATE_SCRIPT.parent), *sys.path]):
    import convert_work
    import verify_work_conversion
    import work_view
    from work_catalog import catalog_id


def load_script():
    spec = importlib.util.spec_from_file_location("convert_work", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def chain_id(item, rev, kind):
    seed = json.dumps(["work-item-chain-conversion-v5", item, rev, kind],
                      separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(seed).hexdigest()[:32]


def legacy_chain_id(item, rev, kind):
    seed = json.dumps(["work-item-chain-conversion-v1", item, rev, kind],
                      separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(seed).hexdigest()[:32]


def legacy_inventory_id(item, rev, status):
    seed = json.dumps(["work-item-conversion-v1", item, rev, status],
                      separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(seed).hexdigest()[:32]


def expected_id(body, refs):
    return hashlib.sha256(canonical(["work-item-conversion-v2", body, refs])).hexdigest()[:32]


class WorkConversion(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items


    def env(self):
        variables = dict(os.environ)
        variables["MIZU_CONFIG"] = str(self.file)
        variables["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + variables.get("PYTHONPATH", "")
        # Keep the child locale intact to exercise UTF-8 machine output.
        return variables

    def convert(self, *args):
        return subprocess.run([sys.executable, str(SCRIPT), "sample", *args],
                              capture_output=True, text=True, encoding="utf-8", env=self.env(),
                              check=False)

    def convert_in_process(self, *args):
        """Run the converter and its CLI calls without repeated Python children."""
        with (patch.dict(os.environ, MIZU_CONFIG=str(self.file)),
              patch.object(convert_work, "cli", self.converter_cli_in_process)):
            return capture_main(convert_work.main, ["sample", *args])

    def cli_json(self, *args):
        result = subprocess.run(
            [sys.executable, "-m", "mizu", "--config", str(self.file), *args],
            capture_output=True, text=True, encoding="utf-8", env=self.env(), check=True)
        return json.loads(result.stdout)

    def messages(self):
        page = self.cli_json("queue", "sample", "read", "work", "--host",
                             "--cursor", "0", "--limit", "100")
        return page["messages"]

    def messages_in_process(self):
        page = json.loads(self.converter_cli_in_process(
            ["queue", "sample", "read", "work", "--host", "--cursor", "0", "--limit", "100"]))
        return page["messages"]

    def make_item(self, key, title, description, *, scope=None, origin=None):
        options = {}
        if scope is not None:
            options["scope"] = scope
        if origin is not None:
            options["origin"] = origin
        record = self.store.create(idempotency_key=key, title=title, actor="worker",
                                   description=description, **options)
        return record["record"]["work_item"]["id"]

    def make_snapshot(self, run):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        verification = {"passed": True, "code_digest": captured["code_digest"], "run": run}
        snapshot = self.project.snapshots.create(
            captured, goal="Goal", state="State", run=run, outcome="done",
            summary="Snapshot", verification=verification)
        self.project.snapshots.publish(snapshot)
        return snapshot

    def seed_fingerprint(self):
        root = self.project.root / "work-items"
        return {path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in sorted(root.rglob("*")) if path.is_file()}

    def test_open_and_closed_items_become_exact_declared_messages(self):
        opened = self.make_item("open", "Open item", "Open description", scope="Open scope")
        dropped = self.make_item("dropped", "Dropped item", "Dropped description")
        self.store.transition(dropped, expected_rev=1, status="dropped", actor="worker",
                              reason="No longer needed")
        done = self.make_item("done", "Done item", "Done description")
        snapshot = self.make_snapshot("conversion-run")
        self.store.transition(done, expected_rev=1, status="doing", actor="worker")
        bind_delivery(self.project, done, snapshot["id"], expected_rev=2)
        self.store.transition(done, expected_rev=3, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        doing = self.make_item("doing", "Doing item", "Doing description")
        self.store.transition(doing, expected_rev=1, status="doing", actor="worker")

        result = self.convert()
        self.assertEqual(result.returncode, 0, result.stderr)
        messages = self.messages()
        by_item = {row["body"]["item"]: row for row in messages}
        self.assertEqual(set(by_item), {opened, doing, dropped, done})

        self.assertEqual(by_item[opened]["body"], {
            "kind": "item", "item": opened, "rev": 1, "title": "Open item",
            "status": "open", "body": "Open description", "scope": "Open scope",
            "created_at": self.store.get(opened)["created_at"]})
        self.assertEqual(by_item[doing]["body"], {
            "kind": "item", "item": doing, "rev": 2, "title": "Doing item",
            "status": "doing", "body": "Doing description", "holder": "role:worker",
            "created_at": self.store.get(doing)["created_at"]})
        self.assertEqual(by_item[dropped]["body"], {
            "kind": "item", "item": dropped, "rev": 2, "title": "Dropped item",
            "status": "dropped", "body": "Dropped description",
            "reason": "No longer needed"})
        self.assertEqual(by_item[done]["body"], {
            "kind": "item", "item": done, "rev": 4, "title": "Done item",
            "status": "done", "body": "Done description", "reason": "Finished",
            "snapshot": snapshot["id"]})

        for row in messages:
            self.assertRegex(row["id"], MESSAGE_ID)
            self.assertLessEqual(set(row["body"]), set(SCHEMA))
            self.assertEqual(row["refs"], [])
            self.assertEqual(row["id"], expected_id(row["body"], []))
            self.assertNotIn("checks", row["body"])  # not exposed by the inventory
        self.assertEqual(len({row["id"] for row in messages}), len(messages))

    def test_retry_with_same_ids_does_not_duplicate_messages(self):
        item = self.make_item("open", "Open item", "Open description")
        queue = self.project.kernel_queues
        body = {"kind": "item", "item": item, "rev": 1,
                "title": "Open item", "status": "open", "body": "Open description"}
        legacy = legacy_inventory_id(item, 1, "open")
        queue.append("work", body, "host", id=legacy)
        first = self.convert_in_process()
        self.assertEqual(first.returncode, 0, first.stderr)
        before = self.messages_in_process()

        second = self.convert_in_process()
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(self.messages_in_process(), before)
        self.assertEqual([(r["id"], r["refs"]) for r in before],
                         [(legacy, []), (expected_id(
                             {**body, "created_at": self.store.get(item)["created_at"]}, [legacy]),
                             [legacy])])

        # A later source revision creates a new projection which links the
        # older snapshots; the exact evidence is stable on retry.
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        delivery = self.project.root / "queues" / "work" / "delivery"
        delivered = set(delivery.rglob("*.json"))
        result = self.convert_in_process("--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(set(delivery.rglob("*.json")), delivered)
        planned = json.loads(result.stdout)
        refs = [before[-1]["id"], legacy]
        self.assertEqual(planned["refs"], refs)
        self.assertEqual(planned["body"]["status"], "doing")
        self.assertEqual(planned["body"]["rev"], 2)
        result = self.convert_in_process()
        self.assertEqual(result.returncode, 0, result.stderr)
        newest = self.messages_in_process()[-1]
        self.assertEqual((newest["id"], newest["refs"]),
                         (expected_id(planned["body"], refs), refs))

    def test_dry_run_plans_bodies_without_appending(self):
        item = self.make_item("open", "Open item", "Open description")
        result = self.convert("--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        planned = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(len(planned), 1)
        self.assertEqual(planned[0]["id"], expected_id(planned[0]["body"], []))
        self.assertEqual(planned[0]["body"]["item"], item)
        self.assertEqual(planned[0]["refs"], [])
        self.assertEqual(self.messages(), [])

    def test_malformed_inventory_invalid_json_and_cli_failure_refuse(self):
        module = load_script()
        empty = {"items": [], "cursor": None, "next_cursor": None, "total": 0,
                 "overflow_count": 0, "truncated": False}
        bad_row = {"open": {**empty, "total": 1, "items": [
                       {"id": "wi_" + "a" * 32, "rev": 1, "title": "x", "status": None}]},
                   "closed": {**empty, "coverage_complete": True}}
        clean_audit = json.dumps({"items": 1, "index": "complete", "consistent": True,
                                  "repaired": False, "corrupt": [], "corrupt_count": 0,
                                  "divergent": [], "divergent_count": 0})
        cases = (
            ("{", "invalid inventory JSON"),
            (json.dumps(bad_row), "malformed inventory row"),
        )
        for raw, expected in cases:
            with self.subTest(expected=expected), patch.object(
                    module, "cli", side_effect=[clean_audit, raw]) as call:
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    code = module.main(["sample"])
                self.assertEqual(code, 1)
                self.assertIn(expected, stderr.getvalue())
                self.assertLessEqual(len(stderr.getvalue()), 1024)
                self.assertEqual(call.call_count, 2)  # audit and inventory; no append

        with patch.object(module, "cli", side_effect=module.ConversionError("CLI failed: boom")) as call:
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                code = module.main(["sample"])
            self.assertEqual(code, 1)
            self.assertIn("CLI failed: boom", stderr.getvalue())
            self.assertEqual(call.call_count, 1)

        for args in (["sample", "--limit", "0"], ["sample", "--closed", "0"],
                     ["sample", "--closed", "101"]):
            with self.subTest(args=args), patch.object(module, "cli") as call:
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    code = module.main(args)
                self.assertEqual(code, 1)
                self.assertIn("must be an integer", stderr.getvalue())
                call.assert_not_called()

    def test_conversion_does_not_change_the_work_item_store(self):
        self.make_item("open", "Open item", "Open description")
        before_files = self.seed_fingerprint()
        before_records = self.store.current_items()
        result = self.convert()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.seed_fingerprint(), before_files)
        self.assertEqual(self.store.current_items(), before_records)
        audit = self.store.audit()
        self.assertTrue(audit["consistent"])
        self.assertEqual(audit["items"], 1)

    def convert_chain(self, item, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), "--project-root", str(self.project.root),
             "--item", item, *args],
            capture_output=True, text=True, encoding="utf-8", env=self.env(), check=False)

    def convert_chain_in_process(self, item, *args):
        with (patch.dict(os.environ, MIZU_CONFIG=str(self.file)),
              patch.object(convert_work, "cli", self.converter_cli_in_process)):
            return capture_main(convert_work.main, ["--project-root", str(self.project.root),
                                                    "--item", item, *args])

    def converter_cli_in_process(self, argv, *, stdin=None):
        result = capture_main(cli_main, ["--config", str(self.file), *argv], stdin=stdin)
        if result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip() or "no diagnostic"
            raise convert_work.ConversionError("CLI failed: " + convert_work.bounded(detail))
        return result.stdout

    def verify_conversion(self, *args):
        return subprocess.run([sys.executable, str(GATE_SCRIPT), "--project-root",
                               str(self.project.root), *args], capture_output=True, text=True,
                              encoding="utf-8", env=self.env(), check=False)

    def verification_cli(self, argv):
        # Only forward the gate's inventory/audit and host history reads for this fixture.
        inventory = argv[:2] == ["work-items", self.project.name] and all(
            not arg.startswith("-") or arg in {"--audit", "--limit", "--closed", "--cursor",
                                               "--closed-cursor"} for arg in argv[2:])
        history = argv[:5] == ["queue", self.project.name, "read", "work", "--host"]
        if not (inventory or history):
            self.fail(f"Unexpected verification CLI call: {argv!r}")
        result = capture_main(cli_main, ["--config", str(self.file), *argv])
        if result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip() or "no diagnostic"
            raise convert_work.ConversionError("CLI failed: " + convert_work.bounded(detail))
        return result.stdout

    def verify_conversion_in_process(self, *args):
        with (patch.dict(os.environ, MIZU_CONFIG=str(self.file)),
              patch.object(convert_work, "cli", self.verification_cli)):
            return capture_main(verify_work_conversion.main,
                                ["--project-root", str(self.project.root), *args])

    def view_in_process(self, *args):
        with patch.dict(os.environ, MIZU_CONFIG=str(self.file)):
            return capture_main(work_view.main, [self.project.name, *args])

    def catalog_store(self):
        # Add just the opt-in queues; the standard fixture already declares work.
        examples = (GATE_SCRIPT.parent / "queues.toml").read_text(encoding="utf-8")
        catalog = examples[examples.index("[queues.work_catalog]"):
                           examples.index("[queues.work_lineage]")]
        with self.file.open("a", encoding="utf-8") as config:
            config.write("\n" + catalog)
        return QueueStore(self.project.root, load(self.file).queues)

    def converted_item(self, status):
        item = self.make_item(status, status, "Catalog coverage fixture")
        if status != "open":
            self.store.transition(item, expected_rev=1, status=status, actor="worker",
                                  reason="Catalog coverage fixture")
        _, chain = load_script().chain_plan(self.project.root, item, SCHEMA)
        for row in chain:
            self.project.kernel_queues.append("work", row["body"], "host", id=row["id"],
                                              refs=row.get("refs", []))
        return item

    def put_candidate(self, queue, item, activation_rev=1):
        seed = chain_id(item, 1, "item")
        return queue.append("work_catalog", {"kind": "active", "item": item, "seed_event": seed},
                            "role:worker", id=catalog_id(item, seed, activation_rev))["id"]

    def assert_catalog_refused(self, message, *args):
        refused = self.verify_conversion_in_process("--catalog-coverage", *args)
        self.assertEqual(refused.returncode, 1, refused.stderr)
        self.assertEqual(refused.stdout, "")
        self.assertIn(message, refused.stderr)

    def test_default_gate_does_not_require_catalog_queues(self):
        self.converted_item("open")
        self.converted_item("doing")
        self.converted_item("dropped")
        self.assertNotIn("work_catalog", self.project.config.queues)
        before = self.seed_fingerprint()

        ordinary = self.verify_conversion_in_process()
        self.assertEqual(ordinary.returncode, 0, ordinary.stderr)
        self.assertEqual(json.loads(ordinary.stdout),
                         {"project": "sample", "checked": 3, "matched": True})
        self.assertEqual(self.seed_fingerprint(), before)

    def test_catalog_coverage_refuses_extra_candidate_without_work(self):
        extra = "wi_" + "e" * 32
        self.put_candidate(self.catalog_store(), extra)
        self.assert_catalog_refused(f"incomplete catalog evidence for {extra}: missing_work")

    def test_catalog_coverage_refuses_duplicate_and_unproven_removed_candidates(self):
        opened = self.converted_item("open")
        queue = self.catalog_store()
        self.put_candidate(queue, opened)
        duplicate = self.put_candidate(queue, opened, activation_rev=2)
        self.assert_catalog_refused("duplicate catalog candidate")
        queue.remove(duplicate, "role:worker")
        self.assert_catalog_refused("retirement receipt is missing for catalog tombstone")

    def test_catalog_coverage_refuses_unexhausted_catalog_pages(self):
        queue = self.catalog_store()
        for i in range(65):  # One more than a catalog page; no work history to page.
            self.put_candidate(queue, f"wi_{i:032x}")
        self.assert_catalog_refused("catalog query exceeds 1 pages", "--pages", "1")

    def test_chain_conversion_carries_origin_as_canonical_json(self):
        message_id = "a" * 32
        text_item = self.make_item("origin-text", "Text origin", "Described",
                                   origin=message_id)
        result = self.convert_chain(text_item, "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(rows[0]["body"]["origin"], canonical(message_id).decode("utf-8"))
        self.assertEqual(json.loads(rows[0]["body"]["origin"]), message_id)
        for row in rows[1:]:
            self.assertNotIn("origin", row["body"])

        # Legacy structured origins cannot be created by the product API but
        # remain readable from stored seeds, so test that shape at the emitter.
        structured = {"message": message_id, "kind": "proposal"}
        body = load_script().chain_body(
            {"title": "Structured origin", "status": "open", "origin": structured,
             "created_at": "2030-01-01T00:00:00+00:00"},
            "wi_" + "b" * 32, 1, "item", SCHEMA)
        self.assertEqual(body["origin"], canonical(structured).decode("utf-8"))
        self.assertEqual(json.loads(body["origin"]), structured)

    def test_chain_conversion_carries_item_creator(self):
        item = self.make_item("creator", "Creator item", "Described")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        result = self.convert_chain(item, "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(rows[0]["body"]["creator"], "worker")
        # A later event carries its own ordinary actor, not the creator.
        self.assertEqual([row["body"].get("creator") for row in rows[1:]], [None] * (len(rows) - 1))

    def test_chain_conversion_preserves_smoke_refs_and_upgrades_old_ids(self):
        from mizu import smoke_retention
        from mizu.fs import now

        refs = [f"{letter * 32}" for letter in "abc"]
        for smoke_id in refs:
            smoke_retention.publish(
                self.project.config.data, smoke_id,
                {"status": "pass", "time": now(), "result": {"synthetic": True}}, None)
        created = self.store.create(idempotency_key="smoke-refs", title="Smoke refs",
                                    actor="worker", smoke_refs=[refs[0]])
        item = created["record"]["work_item"]["id"]
        self.store.transition(
            item, expected_rev=1, status="blocked", actor="worker",
            smoke_refs=[refs[2]],
            wait={"kind": "code_change",
                  "smoke_refs": [refs[1]]})

        converter = load_script()
        planned = converter.chain_plan(self.project.root, item, SCHEMA)[1]
        self.assertTrue(all(row["id"] == converter.chain_message_id_v5(
            item, row["body"]["rev"], row["body"]["kind"])
                            for row in planned[:-1]))
        self.assertTrue(converter._archival_chain_candidate(
            planned[0]["body"], planned[0]["id"]))
        self.assertEqual(planned[0]["body"]["smoke_refs"], [refs[0]])
        transition = next(row for row in planned
                          if row["body"]["kind"] == "transition"
                          and row["body"]["rev"] == 2)
        wait = next(row for row in planned if row["body"]["kind"] == "wait")
        self.assertEqual(transition["body"]["smoke_refs"], [refs[2]])
        self.assertEqual(json.loads(wait["body"]["body"])["smoke_refs"], [refs[1]])

        # Previously emitted v2 bodies remain immutable. Reconstruct that
        # generation without smoke refs or created_at, then prove v5 wins replay.
        old_events = []
        previous = None
        for event in planned[:-1]:
            body = copy.deepcopy(event["body"])
            body.pop("created_at", None)
            body.pop("smoke_refs", None)
            if body["kind"] == "wait":
                payload = json.loads(body["body"])
                payload.pop("smoke_refs", None)
                body["body"] = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                                          separators=(",", ":"), allow_nan=False)
            identifier = converter.chain_message_id(item, body["rev"], body["kind"])
            refs_to_previous = [] if previous is None else [previous]
            old_events.append({"queue": "work", "seq": len(old_events) + 1,
                               "author": "host", "id": identifier, "body": body,
                               "refs": refs_to_previous})
            previous = identifier
        manifest = converter.chain_manifest(old_events)
        last = old_events[-1]["body"]
        old_seal_body = {"kind": "transition", "item": item, "rev": last["rev"],
                         "title": last["title"], "status": last["status"],
                         "reason": converter.CHAIN_SEAL_REASON,
                         "body": converter.canonical(manifest).decode("utf-8").rstrip("\n")}
        old_seal = {"queue": "work", "seq": len(old_events) + 1, "author": "host",
                    "id": converter.chain_seal_id(item, manifest["count"], manifest["digest"]),
                    "body": old_seal_body, "refs": [manifest["last"]]}
        new_rows = []
        next_seq = old_seal["seq"] + 1
        for event in planned:
            new_rows.append({"queue": "work", "seq": next_seq, "author": "host",
                             "id": event["id"], "body": copy.deepcopy(event["body"]),
                             "refs": list(event.get("refs", []))})
            next_seq += 1
        views = work_view.project([*old_events, old_seal, *new_rows], SCHEMA)
        self.assertEqual(len(views), 1)
        self.assertEqual(views[0]["smoke_refs"], [refs[2]])
        self.assertEqual(views[0]["wait"]["smoke_refs"], [refs[1]])

        result = self.convert_chain(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        emitted = self.messages()
        replayed, = work_view.project(emitted, SCHEMA)
        self.assertEqual(replayed["smoke_refs"], [refs[2]])
        self.assertEqual(replayed["wait"]["smoke_refs"], [refs[1]])

    def test_smoke_ref_v5_chain_keeps_completion_reopen_markers(self):
        from mizu import smoke_retention
        from mizu.fs import now

        smoke_id = "d" * 32
        smoke_retention.publish(
            self.project.config.data, smoke_id,
            {"status": "pass", "time": now(), "result": {"synthetic": True}}, None)
        created = self.store.create(idempotency_key="smoke-ref-reopen", title="Reopen refs",
                                    actor="worker", smoke_refs=[smoke_id])
        item = created["record"]["work_item"]["id"]
        snapshot = self.make_snapshot("smoke-ref-reopen")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        bind_delivery(self.project, item, snapshot["id"], expected_rev=2)
        self.store.transition(item, expected_rev=3, status="done", actor="worker",
                              reason="Completed", snapshot_id=snapshot["id"])
        reopened = self.store.reopen(item, expected_rev=4, reason="Challenge",
                                     actor="1reviewer")

        result = self.convert_chain(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = self.messages()
        transition = next(row for row in rows
                          if row["body"]["kind"] == "transition"
                          and row["body"]["rev"] == reopened["rev"])
        self.assertEqual(transition["id"], convert_work.chain_message_id_v5(
            item, reopened["rev"], "transition"))
        seal = next(row for row in rows if row["body"].get("reason") ==
                    convert_work.CHAIN_SEAL_REASON)
        manifest = json.loads(seal["body"]["body"])
        self.assertEqual(manifest["reopens"][0][0], transition["id"])
        view, = work_view.project(rows, SCHEMA, snapshot_lookup=self.project.snapshots.binding)
        self.assertEqual((view["status"], view["smoke_refs"]), ("open", [smoke_id]))

    def test_source_smoke_refs_are_validated_as_unique_exact_ids(self):
        item = self.make_item("bad-smoke-refs", "Bad refs", "Description")
        seed, = self.store.history(item)
        module = load_script()
        for refs in (["g" * 32], ["a" * 32, "a" * 32]):
            corrupted = {**seed, "smoke_refs": refs}
            with self.subTest(refs=refs), self.assertRaisesRegex(
                    module.ConversionError, "smoke_refs"):
                module.validate_seed(corrupted, item, imported=False)
        with self.assertRaisesRegex(module.ConversionError, "smoke_refs"):
            module.wait_field({"kind": "code_change", "digest": "a" * 64,
                               "smoke_refs": ["not-a-smoke-id"]})

    def test_reopen_marker_roundtrips_and_upgrades_an_existing_seal(self):
        item = self.make_item("reopened", "Reopened", "Reopen description")
        snapshot = self.make_snapshot("reopen-conversion")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        bind_delivery(self.project, item, snapshot["id"], expected_rev=2)
        self.store.transition(item, expected_rev=3, status="done", actor="worker",
                              reason="Completed", snapshot_id=snapshot["id"])
        reopened = self.store.reopen(item, expected_rev=4, reason="Challenge 日本語",
                                     actor="1reviewer")
        self.assertEqual(reopened["reopen"]["challenger"], "1reviewer")

        converter = load_script()
        planned = converter.chain_plan(self.project.root, item, SCHEMA)[1]
        manifest = json.loads(planned[-1]["body"]["body"])
        self.assertEqual(manifest["version"], 2)
        challenge = next(row for row in planned
                         if row["body"]["kind"] == "transition"
                         and row["body"]["rev"] == reopened["rev"])
        self.assertEqual(challenge["body"]["reason"], reopened["reason"])
        self.assertEqual(manifest["reopens"], [[
            challenge["id"], reopened["rev"], reopened["reopen"]["challenged_rev"],
            reopened["reopen"]["challenger"], reopened["reopen"]["reason_digest"]]])

        # Simulate a previously emitted version-1 seal. Event ids, bodies and
        # refs are unchanged, so the new converter can retry those rows and add
        # the metadata-complete seal under its new deterministic id.
        events = planned[:-1]
        old_manifest = converter.chain_manifest(events)
        last = events[-1]
        old_seal_body = {
            "kind": "transition", "item": item, "rev": last["body"]["rev"],
            "title": last["body"]["title"], "status": last["body"]["status"],
            "reason": converter.CHAIN_SEAL_REASON,
            "body": canonical(old_manifest).decode("utf-8").rstrip("\n")}
        queue = self.project.kernel_queues
        for row in events:
            queue.append("work", row["body"], "host", id=row["id"], refs=row.get("refs", []))
        old_seal_id = converter.chain_seal_id(
            item, old_manifest["count"], old_manifest["digest"])
        queue.append("work", old_seal_body, "host", id=old_seal_id, refs=[last["id"]])

        result = self.convert_chain_in_process(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        messages = self.messages_in_process()
        self.assertEqual(sum(row["body"].get("reason") == converter.CHAIN_SEAL_REASON
                             for row in messages), 2)
        viewed = self.view_in_process()
        self.assertEqual(viewed.returncode, 0, viewed.stderr)
        view = json.loads(viewed.stdout)["items"][0]
        self.assertEqual(view["reopen"], reopened["reopen"])
        self.assertEqual(view["reason"], reopened["reason"])
        gate = self.verify_conversion_in_process()
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertTrue(json.loads(gate.stdout)["matched"])

        revision_path = self.project.root / "work-items" / item / f"{reopened['rev']}.json"
        corrupted = json.loads(revision_path.read_text(encoding="utf-8"))
        corrupted["reopen"]["reason_digest"] = "0" * 64
        revision_path.write_bytes(canonical(corrupted))
        before = self.messages_in_process()
        refused = self.convert_chain_in_process(item)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("reason digest", refused.stderr)
        self.assertEqual(self.messages_in_process(), before)

    def test_code_change_resolution_roundtrips_through_userland_gate(self):
        from mizu import work_item_resolution

        self.assertEqual(load_script().MAX_WAIT_RESOLUTION_BYTES,
                         work_item_resolution.MAX_RESOLUTION_BYTES)
        item = self.make_item("resolved-wait", "Resolved wait", "Wait resolution description",
                              scope="Wait resolution scope")
        blocked = self.store.transition(item, expected_rev=1, status="blocked", actor="worker",
                                        wait={"kind": "code_change"})
        (self.project.workspace / "wait-resolution-change.txt").write_text(
            "a later source snapshot", encoding="utf-8")
        snapshot = self.make_snapshot("wait-resolution")
        work_item_resolution.reconcile(self.project, "worker", limit=10)
        opened = self.store.get(item)
        resolution = opened["wait_resolution"]
        self.assertEqual((opened["status"], opened["holder"], opened["rev"]),
                         ("open", "worker", blocked["rev"] + 1))
        self.assertEqual(resolution["wait_rev"], blocked["rev"])
        self.assertEqual(resolution["wait_digest"],
                         hashlib.sha256(canonical(blocked["wait"])).hexdigest())
        self.assertEqual(resolution["evidence"], {
            "snapshot_id": snapshot["id"], "code_digest": snapshot["code_digest"]})

        revision_path = self.project.root / "work-items" / item / f"{opened['rev']}.json"
        original_revision = revision_path.read_bytes()
        corruptions = (
            ("wait digest", lambda value: value.update(wait_digest="0" * 64),
             "wait resolution binding"),
            ("resolution kind", lambda value: value.update(kind="superseded"),
             "wait resolution evidence"),
        )
        for label, corrupt, expected in corruptions:
            with self.subTest(corruption=label):
                corrupted = json.loads(original_revision)
                corrupt(corrupted["wait_resolution"])
                revision_path.write_bytes(canonical(corrupted))
                refused = self.convert_chain_in_process(item, "--dry-run")
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn(expected, refused.stderr)
        revision_path.write_bytes(original_revision)

        before_files = self.seed_fingerprint()
        result = self.convert_chain_in_process(item, "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        transition = next(row for row in rows if row["body"].get("kind") == "transition"
                          and row["body"].get("rev") == opened["rev"])
        self.assertEqual(transition["body"]["reason"], "mizu:wait-resolution-v1")
        bundle = json.loads(transition["body"]["proof_bundle"])
        self.assertEqual(bundle, {key: resolution[key]
                                  for key in ("wait_rev", "wait_digest", "evidence")})
        self.assertEqual(transition["body"]["proof"],
                         hashlib.sha256(canonical(bundle)).hexdigest())

        converter = load_script()
        self.assertEqual(rows[0]["id"], converter.chain_message_id_v5(item, 1, "item"))
        old_events = []
        for row in rows[:-1]:
            body = copy.deepcopy(row["body"])
            body.pop("created_at", None)
            if body.get("kind") == "transition" and body.get("rev") == opened["rev"]:
                body["reason"] = opened["reason"]
                body.pop("proof", None)
                body.pop("proof_bundle", None)
            identifier = converter.chain_message_id(item, body["rev"], body["kind"])
            refs = [] if not old_events else [old_events[-1]["id"]]
            old_events.append({"id": identifier, "body": body, "refs": refs})
        old_manifest = converter.chain_manifest(old_events)
        old_seal_body = copy.deepcopy(rows[-1]["body"])
        old_seal_body["body"] = converter.canonical(old_manifest).decode("utf-8").rstrip("\n")
        old_rows = old_events + [{
            "id": converter.chain_seal_id(item, old_manifest["count"], old_manifest["digest"]),
            "body": old_seal_body, "refs": [old_events[-1]["id"]],
        }]
        for row in old_rows:
            self.project.kernel_queues.append("work", row["body"], "host",
                                              id=row["id"], refs=row["refs"])

        # Re-conversion must use fresh ids for the changed proof-bearing bodies;
        # old append-only v2 rows remain valid archival evidence.
        converted = self.convert_chain_in_process(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        viewed = subprocess.run([sys.executable, str(VIEW_SCRIPT), "sample"],
                                capture_output=True, text=True, encoding="utf-8", env=self.env(), check=False)
        self.assertEqual(viewed.returncode, 0, viewed.stderr)
        view = json.loads(viewed.stdout)["items"][0]
        self.assertEqual(view["wait_resolution"], bundle)
        gate = subprocess.run([sys.executable, str(GATE_SCRIPT), "--project-root",
                               str(self.project.root)], capture_output=True, text=True, encoding="utf-8",
                              env=self.env(), check=False)
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout), {
            "project": self.project.name, "checked": 1, "matched": True})
        self.assertEqual(self.seed_fingerprint(), before_files)

    def test_dropped_to_done_correction_roundtrips_through_userland_gate(self):
        item = self.make_item("corrected", "Corrected item", "Correction description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("dropped-correction")
        self.config = dataclasses.replace(
            self.config, sandbox=dataclasses.replace(self.config.sandbox, check_reuse=True))
        self.project = Project(self.config, self.project.name)
        self.store = self.project.work_items
        scope = acceptance.scope(self.project)
        self.assertIsNotNone(scope)
        acceptance._retain(self.project.root, {"schema": 1,
            "code_digest": snapshot["code_digest"], "scope": scope, "passed": True,
            "producer": {"kind": "verify", "id": "a" * 32, "run": "a" * 32},
            "commands": [{"id": "b" * 32, "exit_code": 0, "reason": "exited"}]})
        bind_delivery(self.project, item, snapshot["id"], expected_rev=2)
        dropped = self.store.transition(item, expected_rev=3, status="dropped", actor="worker",
                                        reason="Initially classified incorrectly")
        correction_reason = "Restore the completed disposition"
        done = self.store.transition(item, expected_rev=dropped["rev"], status="done",
                                     actor="worker", reason=correction_reason,
                                     snapshot_id=snapshot["id"])

        result = self.convert_chain_in_process(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [row for row in self.messages_in_process() if row["body"].get("item") == item]
        correction = next(row for row in rows if row["body"].get("kind") == "transition"
                          and row["body"].get("rev") == done["rev"])
        self.assertEqual(correction["body"]["status"], "done")
        self.assertEqual(correction["body"]["reason"], correction_reason)
        self.assertEqual(correction["body"]["snapshot"], snapshot["id"])
        receipt = next(row for row in rows if row["body"].get("kind") == "completion"
                       and row["body"].get("rev") == done["rev"])
        proof_fields = ("verification", "delivered_tree", "delivery", "delivery_schema",
                        "verification_scope", "completion_policy", "completion_evidence")
        proof_bundle = json.loads(receipt["body"]["proof_bundle"])
        expected = {key: done[key] for key in proof_fields if done.get(key) is not None}
        expected["delivery"] = {**done["delivery"], "scope_digest": None}
        self.assertEqual(proof_bundle, expected)
        self.assertEqual(receipt["body"]["proof"],
                         hashlib.sha256(canonical(proof_bundle)).hexdigest())

        viewed = self.view_in_process()
        self.assertEqual(viewed.returncode, 0, viewed.stderr)
        view = json.loads(viewed.stdout)["items"][0]
        self.assertEqual((view["status"], view["reason"], view["snapshot"]),
                         (done["status"], done["reason"], done["snapshot_id"]))
        gate = self.verify_conversion_in_process()
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout), {
            "project": self.project.name, "checked": 1, "matched": True})

    def test_conversion_refuses_missing_revision_or_queue_fields_in_native_delivery(self):
        item = self.make_item("bad-binding", "Binding", "Malformed delivery")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("bad-binding-run")
        record = bind_delivery(self.project, item, snapshot["id"], expected_rev=2)
        module = load_script()
        for delivery in ({"snapshot_id": snapshot["id"], "code_digest": snapshot["code_digest"]},
                         {**record["delivery"], "scope_digest": None}):
            with self.subTest(delivery=delivery):
                path = self.project.root / "work-items" / item / "3.json"
                path.write_bytes(canonical({**record, "delivery": delivery}))
                with self.assertRaisesRegex(module.ConversionError, "delivery binding.*shape"):
                    module.chain_plan(self.project.root, item, SCHEMA)

    def test_scope_history_preserves_binding_through_closure(self):
        item = self.make_item("scope-history", "Scope history item",
                              "Scope history description", scope="team-a")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        snapshot = self.make_snapshot("scope-history-run")
        self.store.transition(item, expected_rev=2, status="doing", actor="worker",
                              scope="binding", snapshot_id=snapshot["id"])
        bound = dict(self.store.get(item)["delivery"])
        self.assertEqual(bound, {"binding_rev": 3, "snapshot_id": snapshot["id"],
                                 "code_digest": snapshot["code_digest"]})
        changed = self.store.transition(item, expected_rev=3, status="doing",
                                        actor="worker", scope="team-b")
        self.assertEqual(changed["scope"], "team-b")
        self.assertEqual(changed["delivery"], bound)
        done = self.store.transition(item, expected_rev=4, status="done", actor="worker",
                                     scope="final", snapshot_id=snapshot["id"])
        self.assertEqual(done["delivery"], bound)

        result = self.convert_chain_in_process(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [row for row in self.messages_in_process()
                if row["body"].get("item") == item]
        scoped = next(row for row in rows if row["body"].get("kind") == "transition"
                      and row["body"].get("rev") == changed["rev"])
        self.assertEqual(scoped["body"]["scope"], "team-b")
        delivery = {**bound, "scope_digest": hashlib.sha256(canonical("binding")).hexdigest()}
        self.assertEqual(json.loads(scoped["body"]["delivery"]), delivery)
        receipt = next(row["body"] for row in rows if row["body"]["kind"] == "completion")
        self.assertEqual(json.loads(receipt["proof_bundle"])["delivery"], delivery)
        viewed = self.view_in_process()
        self.assertEqual(viewed.returncode, 0, viewed.stderr)
        view = json.loads(viewed.stdout)["items"][0]
        self.assertEqual((view["status"], view["scope"]), ("done", "final"))
        gate = self.verify_conversion_in_process()
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout), {
            "project": self.project.name, "checked": 1, "matched": True})

    def test_converted_completion_proof_binds_the_stored_evidence(self):
        # Value-pin the digest independently of chain_body: a constant or
        # wrong-field digest must fail this test (reviewer seq 360).
        fields = ("verification", "delivered_tree", "delivery", "delivery_schema",
                  "verification_scope", "completion_policy", "completion_evidence")

        def expected_bundle(record):
            return {name: record[name] for name in fields
                    if record.get(name) is not None}

        def expected_proof(record):
            return hashlib.sha256(canonical(expected_bundle(record))).hexdigest()

        item = self.make_item("proof", "Proof item", "Proof description")
        snapshot = self.make_snapshot("proof-run")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker")
        bind_delivery(self.project, item, snapshot["id"], expected_rev=2)
        self.store.transition(item, expected_rev=3, status="done", actor="worker",
                              reason="Finished", snapshot_id=snapshot["id"])
        native = self.store.get(item)
        record = {**native, "delivery": {**native["delivery"], "scope_digest": None}}

        result = self.convert_chain(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        completion = [row for row in self.messages()
                      if row["body"]["kind"] == "completion"]
        self.assertEqual(len(completion), 1)
        body = completion[0]["body"]
        bundle_bytes = canonical(expected_bundle(record))
        self.assertEqual(body["proof"], expected_proof(record))
        self.assertEqual(body["proof_bundle"], bundle_bytes.decode("utf-8"))
        self.assertEqual(hashlib.sha256(body["proof_bundle"].encode("utf-8")).hexdigest(),
                         body["proof"])
        self.assertEqual(json.loads(body["proof_bundle"]), expected_bundle(record))
        self.assertEqual(body["proof_bundle"],
                         canonical(json.loads(body["proof_bundle"])).decode("utf-8"))

        # One evidence change must move the emitted digest, and the emitter
        # must still agree with an independent computation of the new bundle.
        changed = {**record, "verification": {**record["verification"],
                                              "code_digest": "0" * 64},
                   "verification_scope": "1" * 64,
                   "completion_evidence": {"statement": "Attested",
                                           "evidence": {"note": "value pin"}}}
        emitted = load_script().chain_body(changed, item, record["rev"],
                                           "completion", SCHEMA)
        self.assertNotEqual(emitted["proof"], body["proof"])
        self.assertEqual(emitted["proof"], expected_proof(changed))
        self.assertEqual(emitted["proof_bundle"],
                         canonical(expected_bundle(changed)).decode("utf-8"))
        self.assertNotEqual(emitted["proof_bundle"], body["proof_bundle"])
        self.assertEqual(hashlib.sha256(emitted["proof_bundle"].encode("utf-8")).hexdigest(),
                         emitted["proof"])

    def test_chain_conversion_refuses_an_oversized_completion_proof_bundle(self):
        module = load_script()
        record = {"title": "Large evidence", "status": "done",
                  "completion_policy": "holder_attestation_v1",
                  "completion_evidence": {"statement": "\u00e9" * 70000}}
        with self.assertRaisesRegex(module.ConversionError, "byte bound"):
            module.chain_body(record, "wi_" + "a" * 32, 1,
                              "completion", SCHEMA)

    def test_chain_conversion_carries_full_events_with_stable_ids(self):
        description = "Full stored description, never a preview. " * 60
        scope = "Full accepted scope, never a preview. " * 60
        reason = "Full blocked reason, never a preview. " * 60
        completion_reason = "Full completion reason, never a preview. " * 60
        item = self.make_item("chain", "Chain item", description, scope=scope)
        self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        blocked = self.store.transition(item, expected_rev=2, status="blocked", actor="worker",
                                        wait={"kind": "code_change"}, reason=reason)
        wait = blocked["wait"]
        self.store.transition(item, expected_rev=3, status="doing", actor="worker",
                              reason="Resumed")
        snapshot = self.make_snapshot("chain-run")
        bind_delivery(self.project, item, snapshot["id"], expected_rev=4)
        self.store.transition(item, expected_rev=5, status="done", actor="worker",
                              reason=completion_reason, snapshot_id=snapshot["id"])
        before_files = self.seed_fingerprint()

        result = self.convert_chain_in_process(item)
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = self.messages_in_process()
        self.assertEqual(len(rows), 9)
        event_rows, seal = rows[:-1], rows[-1]
        kinds = [row["body"]["kind"] for row in event_rows]
        self.assertEqual(kinds, ["item", "transition", "transition", "wait",
                                 "transition", "transition", "transition", "completion"])
        self.assertEqual((seal["body"]["kind"], seal["body"]["reason"]),
                         ("transition", "chain-seal-v1"))
        manifest = json.loads(seal["body"]["body"])
        self.assertEqual(manifest["count"], len(event_rows))
        self.assertEqual(manifest["last"], event_rows[-1]["id"])
        self.assertEqual(seal["refs"], [event_rows[-1]["id"]])
        seal_seed = json.dumps(["work-item-chain-seal-v1", seal["body"]["item"],
                                manifest["count"], manifest["digest"]],
                               separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        self.assertEqual(seal["id"], hashlib.sha256(seal_seed).hexdigest()[:32])
        by_event = {(row["body"]["rev"], row["body"]["kind"]): row["body"]
                    for row in event_rows}
        self.assertEqual((by_event[(1, "item")]["body"], by_event[(1, "item")]["scope"]),
                         (description, scope))
        created = self.store.get(item)["created_at"]
        self.assertEqual(event_rows[0]["body"]["created_at"], created)
        for row in rows[1:]:
            self.assertNotIn("created_at", row["body"])
        self.assertEqual(by_event[(3, "transition")]["reason"], reason)
        self.assertEqual(by_event[(3, "wait")]["body"],
                         json.dumps(wait, ensure_ascii=False, sort_keys=True,
                                    separators=(",", ":")))
        self.assertEqual(by_event[(3, "wait")]["status"], "blocked")
        self.assertEqual(by_event[(6, "completion")]["reason"], completion_reason)
        self.assertEqual(by_event[(6, "transition")]["snapshot"], snapshot["id"])
        self.assertEqual(by_event[(6, "completion")]["snapshot"],
                         by_event[(6, "transition")]["snapshot"])
        viewed = self.view_in_process()
        self.assertEqual(viewed.returncode, 0, viewed.stderr)
        view = json.loads(viewed.stdout)["items"][0]
        self.assertEqual(view["snapshot"], by_event[(6, "transition")]["snapshot"])
        self.assertEqual(view["created_at"], created)
        # A source revision may not substitute another valid creation time.
        revision = self.project.root / "work-items" / item / "2.json"
        original = revision.read_bytes()
        revision.write_bytes(canonical({**json.loads(original), "created_at": "2030-01-01T00:00:00Z"}))
        try:
            with self.assertRaisesRegex(convert_work.ConversionError, "immutable creation data"):
                convert_work.chain_plan(self.project.root, item, SCHEMA)
        finally:
            revision.write_bytes(original)
        self.assertEqual(by_event[(2, "transition")]["holder"], "role:worker")
        self.assertNotIn("holder", by_event[(6, "completion")])
        for row in rows:
            body = row["body"]
            self.assertLessEqual(set(body), set(SCHEMA))
            self.assertTrue(set(body).isdisjoint(
                {"description_preview", "scope_preview", "reason_preview"}))
            self.assertRegex(row["id"], MESSAGE_ID)
            self.assertEqual(len({row["id"] for row in rows}), len(rows))
            if body.get("reason") != "chain-seal-v1":
                self.assertEqual(row["id"], chain_id(body["item"], body["rev"], body["kind"]))
                self.assertNotEqual(row["id"], legacy_chain_id(body["item"], body["rev"],
                                                               body["kind"]))
            self.assertNotEqual(row["id"], legacy_inventory_id(body["item"], body["rev"],
                                                       body["status"]))
        for index, row in enumerate(rows):
            expected_refs = [] if index == 0 else [rows[index - 1]["id"]]
            self.assertEqual(row.get("refs", []), expected_refs)
        self.assertEqual(self.seed_fingerprint(), before_files)

        retry = self.convert_chain_in_process(item)
        self.assertEqual(retry.returncode, 0, retry.stderr)
        self.assertEqual(self.messages_in_process(), rows)
        self.assertEqual(self.seed_fingerprint(), before_files)

    def test_v5_chain_is_selected_over_immutable_inventory_and_v1_projections(self):
        item = self.make_item("migration", "Migration", "Full description")
        inventory = self.convert_in_process()
        self.assertEqual(inventory.returncode, 0, inventory.stderr)
        planned = load_script().chain_plan(self.project.root, item, SCHEMA)[1]
        seed_body = {key: value for key, value in planned[0]["body"].items()
                     if key != "created_at"}
        legacy_id = legacy_chain_id(item, 1, "item")
        legacy = self.cli_json("queue", "sample", "write", "work", "--body",
                               json.dumps(seed_body, ensure_ascii=False), "--id", legacy_id,
                               "--host")
        self.assertEqual(legacy["id"], legacy_id)

        converted = self.convert_chain_in_process(item)
        self.assertEqual(converted.returncode, 0, converted.stderr)
        rows = self.messages_in_process()
        self.assertEqual(len(rows), 4)  # inventory, prior v1 chain seed, v5 seed and seal
        retained = next(row for row in rows if row["id"] == legacy_id)
        self.assertEqual(retained["body"], seed_body)
        self.assertEqual(retained.get("refs", []), [])

        viewed = self.view_in_process()
        self.assertEqual(viewed.returncode, 0, viewed.stderr)
        state = json.loads(viewed.stdout)["items"]
        self.assertEqual(len(state), 1)
        self.assertEqual(state[0]["item"], item)
        self.assertEqual(state[0]["body"], "Full description")

    def test_chain_conversion_refuses_mixed_or_missing_options(self):
        root = str(self.project.root)
        item = "wi_" + "a" * 32
        cases = (
            ["sample", "--project-root", root, "--item", item],
            ["--project-root", root],
            ["--item", item],
            ["--project-root", root, "--item", item, "--limit", "5"],
            ["--project-root", root, "--item", item, "--closed", "3"],
            ["sample", "--item", item, "--project-root", root],
            ["--project-root", root, "--item", "wi_bad"],
        )
        before_files = self.seed_fingerprint()
        for args in cases:
            with self.subTest(args=args):
                result = self.convert(*args)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertLessEqual(len(result.stderr), 1024)
                self.assertNotIn(root, result.stderr)
        self.assertEqual(self.messages(), [])
        self.assertEqual(self.seed_fingerprint(), before_files)

    def test_chain_conversion_refuses_malformed_oversized_and_missing_files(self):
        item = self.make_item("chain-bad", "Chain item", "Stored description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        directory = self.project.root / "work-items" / item
        backup = {path.name: path.read_bytes() for path in directory.iterdir()}

        def restore():
            for path in directory.iterdir():
                path.unlink()
            for name, data in backup.items():
                (directory / name).write_bytes(data)

        cases = (
            ("missing seed", lambda: (directory / "create.json").unlink(),
             "create.json is missing"),
            ("oversized seed", lambda: (directory / "create.json").write_bytes(b"x" * 131073),
             "byte bound"),
            ("unexpected seed field",
             lambda: (directory / "create.json").write_text(json.dumps(
                 {**json.loads((directory / "create.json").read_text()), "extra": 1})),
             "unexpected direct shape"),
            ("preview seed field", lambda: (directory / "create.json").write_text(json.dumps(
                 {**json.loads((directory / "create.json").read_text()),
                  "work_item": {**json.loads((directory / "create.json").read_text())["work_item"],
                                "description_preview": "short"}})),
             "unexpected work-item shape"),
            ("malformed revision", lambda: (directory / "2.json").write_text("{"),
             "not valid JSON"),
            ("oversized revision", lambda: (directory / "2.json").write_bytes(b" " * 131594),
             "byte bound"),
            ("gapped revisions", lambda: (directory / "2.json").rename(directory / "4.json"),
             "gapped work-item history"),
            ("unexpected entry", lambda: (directory / "notes.json").write_text("{}"),
             "unexpected work-item directory entry"),
        )
        for label, mutate, expected in cases:
            with self.subTest(case=label):
                restore()
                mutate()
                before_files = self.seed_fingerprint()
                result = self.convert_chain_in_process(item)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn(expected, result.stderr)
                self.assertLessEqual(len(result.stderr), 1024)
                self.assertNotIn(str(self.project.root), result.stderr)
                self.assertEqual(self.messages_in_process(), [])
                self.assertEqual(self.seed_fingerprint(), before_files)
        restore()

    def test_chain_conversion_accepts_imported_seeds_with_and_without_waits(self):
        item = self.make_item("imported", "Imported item", "Stored description")
        directory = self.project.root / "work-items" / item
        seed = json.loads((directory / "create.json").read_text())["work_item"]
        wait = {"kind": "code_change", "digest": "a" * 64}
        cases = (
            ({"status": "open"}, ["item"], "open"),
            ({"status": "blocked", "wait": wait}, ["item", "wait"], "blocked"),
        )
        for changes, kinds, status in cases:
            with self.subTest(status=status):
                (directory / "create.json").unlink()
                write_fixture_json(directory / "create.json",
                                   {"kind": "imported", "work_item": {**seed, **changes}})
                before_files = self.seed_fingerprint()
                result = self.convert_chain(item, "--dry-run")
                self.assertEqual(result.returncode, 0, result.stderr)
                rows = [json.loads(line) for line in result.stdout.splitlines()]
                self.assertEqual([row["body"]["kind"] for row in rows[:-1]], kinds)
                self.assertEqual(rows[-1]["body"]["reason"], "chain-seal-v1")
                self.assertEqual(rows[0]["body"]["status"], status)
                self.assertNotIn("creator", rows[0]["body"])
                self.assertEqual(self.seed_fingerprint(), before_files)

    def test_chain_conversion_ignores_only_recognized_temporary_entries(self):
        item = self.make_item("chain-temporary", "Temporary item", "Stored description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        directory = self.project.root / "work-items" / item
        temporary = directory / ".new-Ab_12345"
        temporary.write_text("{}", encoding="utf-8")

        result = self.convert_chain_in_process(item, "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual([row["body"]["kind"] for row in rows[:-1]], ["item", "transition"])
        self.assertEqual(rows[-1]["body"]["reason"], "chain-seal-v1")
        self.assertEqual(self.messages_in_process(), [])

        temporary.unlink()
        (directory / ".new-short").write_text("{}", encoding="utf-8")
        result = self.convert_chain_in_process(item, "--dry-run")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("unexpected work-item directory entry", result.stderr)
        (directory / ".new-short").unlink()

        (directory / ".new-abcdefgh").mkdir()
        result = self.convert_chain_in_process(item, "--dry-run")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("unrecognized work-item temporary", result.stderr)
        (directory / ".new-abcdefgh").rmdir()
        self.assertEqual(self.messages_in_process(), [])

    def test_chain_conversion_refuses_symlinked_work_items_directory(self):
        item = self.make_item("chain-link", "Linked item", "Stored description")
        store_directory = self.project.root / "work-items"
        real_directory = self.project.root / "work-items-real"
        store_directory.rename(real_directory)
        try:
            os.symlink("work-items-real", store_directory)
        except OSError as exc:
            real_directory.rename(store_directory)
            self.skipTest(f"symlink creation unavailable: {exc}")
        try:
            result = self.convert_chain(item)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("pinned store directory", result.stderr)
            self.assertNotIn(str(self.project.root), result.stderr)
            self.assertEqual(self.messages(), [])
        finally:
            store_directory.unlink()
            real_directory.rename(store_directory)

    def test_chain_conversion_rejects_retirement_before_revision_exhaustion(self):
        item = self.make_item("early-retirement", "Not exhausted", "Stored description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        directory = self.project.root / "work-items" / item
        seed = json.loads((directory / "create.json").read_text())["work_item"]
        last = json.loads((directory / "2.json").read_text())
        chain_digest = hashlib.sha256(canonical(seed) + b"\n" + canonical(last) + b"\n")
        request = {"id": item, "expected_rev": 2, "status": "dropped",
                   "actor": "worker", "reason": "Retire too soon"}
        retirement = {"schema": 1, "request": request,
                      "request_sha256": hashlib.sha256(canonical(request)).hexdigest(),
                      "chain_sha256": chain_digest.hexdigest(),
                      "created_at": "2030-01-01T00:00:00+00:00"}
        write_fixture_json(directory / "retirement.json", retirement)
        before_files = self.seed_fingerprint()

        result = self.convert_chain(item, "--dry-run")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("retirement does not bind the exhausted revision", result.stderr)
        self.assertEqual(self.seed_fingerprint(), before_files)
        self.assertEqual(self.messages(), [])

    def test_chain_conversion_includes_a_valid_retirement_completion(self):
        reason = ("Retirement reason stored in full, not a preview. " * 40).strip()
        item = self.make_item("retired", "Retired item", "Stored description")
        self.store.transition(item, expected_rev=1, status="doing", actor="worker",
                              reason="Claimed")
        directory = self.project.root / "work-items" / item
        template = json.loads((directory / "2.json").read_text())
        previous = template
        for rev in range(3, MAX_REVISIONS):
            status = "open" if rev % 2 else "doing"
            record = {**template, "rev": rev, "status": status,
                      "holder": "worker" if status == "doing" else None,
                      "transition": {"from": previous["status"], "to": status}}
            write_fixture_json(directory / f"{rev}.json", record)
            previous = record
        self.assertTrue(self.store.audit(repair=True)["repaired"])
        self.store.transition(item, expected_rev=MAX_REVISIONS - 1, status="doing",
                              actor="worker")
        retired = self.store.transition(item, expected_rev=MAX_REVISIONS, status="dropped",
                                        actor="worker", reason=reason)
        self.assertEqual((retired["status"], retired["rev"], retired["reason"]),
                         ("dropped", MAX_REVISIONS, reason))
        self.assertTrue(self.store.audit()["consistent"])
        before_files = self.seed_fingerprint()

        result = self.convert_chain_in_process(item, "--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(len(rows), MAX_REVISIONS + 2)
        self.assertEqual(rows[-1]["body"]["reason"], "chain-seal-v1")
        self.assertEqual([row["body"]["kind"] for row in rows[:2]],
                         ["item", "transition"])
        completion = rows[-2]
        self.assertEqual(completion["body"]["kind"], "completion")
        self.assertEqual(completion["body"]["reason"], reason)
        self.assertEqual(completion["body"]["status"], "dropped")
        self.assertEqual(completion["body"]["rev"], MAX_REVISIONS)
        self.assertNotIn("snapshot", completion["body"])
        self.assertNotIn("checks", completion["body"])
        self.assertNotIn("holder", completion["body"])
        self.assertEqual(completion["id"], chain_id(item, MAX_REVISIONS, "completion"))

        for row in rows:
            self.project.kernel_queues.append("work", row["body"], "host",
                                              id=row["id"], refs=row.get("refs", []))
        viewed = self.view_in_process()
        self.assertEqual(viewed.returncode, 0, viewed.stderr)
        view = json.loads(viewed.stdout)["items"][0]
        self.assertEqual((view["status"], view["rev"], view["reason"]),
                         ("dropped", MAX_REVISIONS, reason))
        self.assertNotIn("snapshot", view)
        gate = self.verify_conversion_in_process()
        self.assertEqual(gate.returncode, 0, gate.stderr)
        self.assertEqual(json.loads(gate.stdout), {
            "project": self.project.name, "checked": 1, "matched": True})
        self.assertEqual(self.seed_fingerprint(), before_files)


class InventoryQueryRules(unittest.TestCase):
    def test_inventory_requires_an_aware_creation_timestamp_when_supplied(self):
        row = {"id": "wi_" + "a" * 32, "rev": 1, "status": "open", "title": "Title"}
        for fields in ({"created_at": None}, {"created_at": "not a time"},
                       {"created_at": "2030-01-01T00:00:00"}):
            with self.subTest(fields=fields), self.assertRaisesRegex(
                    convert_work.ConversionError, "created_at.*timestamp"):
                convert_work.inventory_body({**row, **fields}, SCHEMA)

    def test_complete_cursor_view_and_count_are_required(self):
        module = load_script()
        body = {"kind": "item", "item": "wi_" + "a" * 32, "rev": 1,
                "title": "Title", "status": "open"}
        row = {"seq": 1, "id": expected_id(body, []), "author": "host", "removed": False,
               "message": {"body": body, "refs": []}}
        first = {"rows": [], "view_at": "2020-01-01T00:00:00+00:00", "next": "second",
                 "pending": True, "more": None, "count": None}
        last = {**first, "rows": [row], "next": None, "pending": False, "more": False, "count": 1}
        with patch.object(module, "query_queue", side_effect=[first, last]) as query:
            self.assertEqual(module.inventory_plan(None, body), {"id": row["id"], **row["message"]})
            self.assertEqual([call.kwargs["cursor"] for call in query.call_args_list], [None, "second"])
        for pages, error in (([first, {**last, "view_at": "2020-01-02T00:00:00+00:00"}], "view"),
                             ([first, {**last, "count": 2}], "coverage"),
                             ([first, {**last, "pending": True}], "coverage"),
                             ([first, first], "continuation"),
                             ([{**last, "rows": [{**row, "message": None}]}], "unavailable"),
                             ([{**first, "next": str(i)} for i in range(module.INVENTORY_QUERY_PAGES)],
                              "page bound")):
            with self.subTest(error=error), patch.object(module, "query_queue", side_effect=pages):
                with self.assertRaisesRegex(module.ConversionError, error):
                    module.inventory_plan(None, body)

    def test_inventory_plan_respects_intrinsic_refs_bound_including_on_retry(self):
        module = load_script()
        body = {"kind": "item", "item": "wi_" + "a" * 32, "rev": 1,
                "title": "Title", "status": "open"}
        def candidate(seq, projection, refs):
            return {"seq": seq, "id": expected_id(projection, refs), "author": "host", "removed": False,
                    "message": {"body": projection, "refs": refs}}

        def plan_for(entries, current=body):
            pages = []
            for i in range(0, len(entries), module.MAX_ROWS):
                rows = entries[i:i+module.MAX_ROWS]
                more = i + len(rows) < len(entries)
                pages.append({"rows": rows, "view_at": "2020-01-01T00:00:00+00:00",
                              "next": str(i) if more else None, "pending": more,
                              "more": None if more else False, "count": None if more else len(entries)})
            with patch.object(module, "query_queue", side_effect=pages):
                return module.inventory_plan(None, current)

        older = [candidate(seq, {**body, "title": str(seq)}, [])
                 for seq in range(module.MAX_REFS, 0, -1)]
        refs = [entry["id"] for entry in older]
        bridge = candidate(module.MAX_REFS + 1, body, refs)
        plan = {"id": bridge["id"], **bridge["message"]}
        self.assertEqual(plan_for(older), plan)
        self.assertEqual(plan_for([bridge, *older]), plan)
        current = {**body, "title": "New current"}
        with self.assertRaisesRegex(module.ConversionError, "refs bound"):
            plan_for([bridge, *older], current)
        with self.assertRaisesRegex(module.ConversionError, "refs bound"):
            plan_for([candidate(module.MAX_REFS + 2, current, []), bridge, *older])

        ahead = {**body, "rev": 2}
        with patch.object(module, "query_queue", return_value={
                "rows": [candidate(1, ahead, [])], "view_at": "2020-01-01T00:00:00+00:00",
                "next": None, "pending": False, "more": False, "count": 1}):
            with self.assertRaisesRegex(module.ConversionError, "precedes an existing projection"):
                module.inventory_plan(None, body)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
