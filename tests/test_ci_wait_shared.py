"""CI source cutover; fake status adapter, no network/deployment changes."""
import dataclasses
import json
from pathlib import Path as _Path
from unittest.mock import patch

from test_ci_waits import CiWaitFixture, SHA
from test_host_records import DECLARATION, KIND
from mizu_development import open_pages
from support import TOOL_DEFINITIONS, ScriptDriver, forget_work_view
from mizu import shared_records
from mizu_development import publisher
from mizu_development import ci_waits, work_wait_results
from mizu.shared_records import ack_handle
from mizu.config import load
from mizu.errors import ConfigError, Denied, LimitExceeded
from mizu.fs import MAX_FRAME, PREVIEW_BYTES, canonical, digest
from mizu.project import Project
from mizu_development.publication import Publication
from mizu.distribution import public_source_identity
from mizu.runtime import Engine, _role_events_due, should_run
from mizu.shared_records import RECORD_BYTES
from mizu.storage import backup, restore
from mizu.unit_prompts import prompt_delta_for, prompt_for


class SharedCiWaitTests(CiWaitFixture):
    def setUp(self):
        super().setUp()
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items

    def page(self, role="worker"):
        return ci_waits.delivery(self.store, role)

    def pending(self, role="worker", limit=10):
        return ci_waits.pending(self.store, role, limit=limit)

    def context(self, role="worker"):
        context = self.reader(capabilities=("finish", "vcs_read", "work_items_read"))
        context.role = self.config.roles[role]
        context.wait_events, context.wait_manifests["ci"] = self.page(role)
        return context

    def complete(self, context, tokens=None, **kwargs):
        args = {"outcome": "wait", "summary": "Handled CI evidence", "state": "Next step.", **kwargs}
        if tokens is not None:
            args["ack_events"] = tokens
        work_wait_results.complete(context, "ci", args)

    def receipts(self):
        return list((self.project.root / "shared-record-receipts").rglob("*.json"))

    def test_default_route_uses_explicit_receipts(self):
        original = self.file.read_text()
        example = (_Path(__file__).resolve().parents[1] / "config/config.example.toml").read_text()
        self.assertNotIn("ci_wait_shared_records", original)
        self.assertNotIn("ci_wait_shared_records", example)
        self.assertNotIn("ci_wait_shared_records", self.config.vcs)
        legacy = original.replace("[vcs]", "[vcs]\nci_wait_shared_records = false", 1)
        self.file.write_text(legacy)
        with self.assertRaises(ConfigError):
            load(self.file)
        self.file.write_text(original)

        item = self.block()
        self.poll()
        context = self.context()
        event = context.wait_events[0]
        self.assertIn("ack_token", event)
        self.assertEqual(self.pending(), context.wait_events)
        self.assertEqual(self.receipts(), [])
        self.complete(context, [])
        self.assertEqual(self.pending(), context.wait_events)
        self.assertEqual(self.receipts(), [])
        self.complete(context, [event["ack_token"]])
        self.assertEqual(len(self.pending()), 0)
        self.assertEqual(len(self.receipts()), 1)

    def test_payload_time_order_holder_and_readonly_wake(self):
        items = [self.block(str(i)) for i in range(3)]
        other = self.block("other", actor="reviewer")
        self.poll()
        self.poll()
        with patch.object(shared_records, "atomic_write", side_effect=AssertionError("read-only")), \
             patch.object(ci_waits, "sync_dir", side_effect=AssertionError("read-only")):
            pending = self.pending()
            self.assertTrue(_role_events_due(self.project, "reviewer"))
            self.assertFalse(_role_events_due(self.project, "worker"))
        self.assertFalse((self.project.root / "shared-records").exists())
        events, manifest = self.page()
        expected = sorted(items, key=lambda i: (i["updated_at"], i["id"]))
        self.assertEqual([e["work_item"] for e in events], [i["id"] for i in expected])
        self.assertEqual(events, pending)
        self.assertNotIn(other["id"], [e["work_item"] for e in events])
        for item, event, entry in zip(expected, events, manifest):
            envelope, computed = ci_waits.shared_store(self.store).get(entry.record_id)
            self.assertEqual(envelope["created_at"], item["updated_at"])
            self.assertEqual(envelope["payload"], ci_waits._evidence(self.store, item))
            self.assertEqual(event["trust"], "external-untrusted")
            self.assertEqual((event["record_digest"], event["ack_token"]), (computed, entry.ack_token))
            self.assertEqual(entry.role, "worker")
        self.assertLessEqual(shared_records.wait_page_bytes(events), MAX_FRAME)
        self.assertEqual(ci_waits.shared_store(self.store).policies["ci.wait"].maximum, RECORD_BYTES)

    def test_omitted_empty_partial_and_replay_are_explicit(self):
        for i in range(3):
            self.block(str(i))
        self.poll()
        self.poll()
        context = self.context()
        self.complete(context)
        self.complete(context, [])
        self.assertEqual(len(self.pending()), 3)
        token = context.wait_events[1]["ack_token"]
        self.complete(context, [token])
        self.complete(context, [token])
        self.assertEqual(len(self.pending()), 2)
        self.assertEqual(len(self.receipts()), 1)
        self.assertFalse(any((self.project.root / "evidence" / "ci-waits").glob("*.ack.json")))
        restarted = Project(self.config, "sample")
        replay, _ = ci_waits.delivery(restarted.work_items, "worker")
        self.assertEqual(replay, self.pending())
        self.assertNotIn(token, [e["ack_token"] for e in replay])

    def test_finish_rejects_unknown_duplicate_foreign_and_cross_revision_tokens(self):
        item = self.block()
        self.poll()
        context = self.context()
        token = context.wait_events[0]["ack_token"]
        args = {"outcome": "wait", "summary": "CI handled", "state": "Next step"}
        for tokens in (["f" * 64], [token, token]):
            with self.assertRaises(Denied):
                context._op_finish({**args, "ack_events": tokens})
            self.assertIsNone(context.finished)
        role = context.role
        context.role = self.config.roles["reviewer"]
        with self.assertRaises(Denied):
            context._op_finish({**args, "ack_events": [token]})
        context.role = role
        # A delivered token settles its exact event even after the unit acts on it.
        self.complete(context, [token])
        self.assertEqual(len(self.receipts()), 1)
        opened = self.store.transition(item["id"], expected_rev=2, status="open", actor="reviewer",
                                       reason="receipt_route_terminal: invalidate prior delivery")
        doing = self.store.transition(opened["id"], expected_rev=opened["rev"], status="doing", actor="reviewer")
        blocked = self.store.transition(doing["id"], expected_rev=doing["rev"], status="blocked",
                                        actor="reviewer", wait=self.wait)
        self.poll()
        fresh = self.delivery_context("reviewer")
        fresh_token = fresh.wait_events[0]["ack_token"]
        self.assertNotEqual(fresh_token, token)
        with self.assertRaises(Denied):
            work_wait_results.validate_selection(fresh, "ci", [token])
        with self.assertRaises(Denied):
            work_wait_results.validate_selection(context, "ci", [fresh_token])
        self.complete(fresh, [fresh_token])
        # Moving the waiter retired the superseded, unpinned receipt.
        self.assertEqual(len(self.receipts()), 1)
        self.assertEqual(fresh.wait_events[0]["rev"], blocked["rev"])
        self.assertEqual(self.store.get(item["id"]), blocked)

    def test_changed_evidence_or_waiter_blocks_delivery_but_not_frozen_ack(self):
        a, b = self.block("a"), self.block("b")
        self.poll()
        context = self.context()
        tokens = [e["ack_token"] for e in context.wait_events]
        path = ci_waits._path(self.store, b)
        raw = path.read_bytes()
        for key, value in (("wait_digest", "a" * 64), ("holder", "reviewer"), ("sha", "d" * 40),
                           ("checks", self.rows(sha="d" * 40)), ("checks", self.rows() + self.rows()),
                           ("conclusion", "failure"), ("trust", "host")):
            changed = json.loads(raw)
            changed[key] = value
            path.write_bytes(canonical(changed))
            with self.subTest(key=key, value=value):
                self.assertNotIn(b["id"], [e["work_item"] for e in self.pending()])
            path.write_bytes(raw)
        # Every later source change is irrelevant to the exact frozen deliveries.
        shared = ci_waits.shared_store(self.store)
        self.complete(context, tokens)
        for entry in context.wait_manifests["ci"]:
            self.assertTrue(shared.received("worker", entry.record_id, entry.record_digest))
        # A re-registered waiter gets a fresh frozen record; the old token is
        # not in its manifest and cannot acknowledge it.
        opened = self.store.transition(b["id"], expected_rev=2, status="open", actor="worker",
                                       reason="Explicitly reopen before registering the changed wait")
        current = self.store.transition(opened["id"], expected_rev=opened["rev"], status="blocked",
                                        actor="worker", wait=self.wait)
        self.poll()
        fresh = self.context()
        fresh_event, = fresh.wait_events
        self.assertEqual(fresh_event["rev"], current["rev"])
        self.assertNotEqual(fresh_event["ack_token"], tokens[1])
        with self.assertRaises(Denied):
            work_wait_results.validate_selection(fresh, "ci", [tokens[1]])
        self.complete(fresh, [fresh_event["ack_token"]])
        retry, = fresh.wait_manifests["ci"]
        self.assertTrue(shared.received("worker", retry.record_id, retry.record_digest))
        # b's superseded, unpinned receipt retired with its envelope.
        self.assertEqual(len(self.receipts()), 2)
        self.assertEqual(self.pending(), [])

    def test_publication_authority_gates_delivery_not_frozen_ack(self):
        item = self.block()
        self.poll()
        context = self.context()
        tokens = [e["ack_token"] for e in context.wait_events]
        self.publication.path("receipt").unlink()
        forget_work_view(self.project.root)  # The wait's receipt is validated on rebuild.
        events, manifest = self.page()
        self.assertEqual(events, [])
        self.assertFalse(manifest)
        self.complete(context, tokens)
        entry, = context.wait_manifests["ci"]
        self.assertTrue(ci_waits.shared_store(self.store).received(
            "worker", entry.record_id, entry.record_digest))
        for error in (Denied("history corrupt"), OSError("history unavailable")):
            with patch.object(self.store, "receipt_wait_items", side_effect=error):
                with self.assertRaises(type(error)):
                    self.page()
                self.complete(context, tokens)  # the frozen ack reads no history
        self.assertEqual(len(self.receipts()), 1)
        self.assertEqual(list((self.project.root / "evidence" / "ci-waits").glob("*.ack.json")), [])

    def test_missing_publication_receipt_does_not_hide_another_waiter(self):
        missing = self.block("missing")
        publication = Publication(self.project.root, "d" * 40, "c" * 64,
                                  "published", "push", projection=public_source_identity({}))
        intent, _ = publication.prepare("approval", "run")
        publication.mark_dispatch()
        receipt = publication.complete(intent, SHA)
        valid_wait = {"kind": "ci", "publication_id": receipt["publication_id"],
                      "checks": ["unit", "lint"]}
        valid = self.block("valid", wait=valid_wait)
        self.poll()
        before, _ = self.page()
        self.assertEqual({event["work_item"] for event in before},
                         {missing["id"], valid["id"]})

        self.publication.path("receipt").unlink()
        forget_work_view(self.project.root)
        events, manifest = self.page()
        self.assertEqual([event["work_item"] for event in events], [valid["id"]])
        self.assertEqual(events[0]["publication_id"], receipt["publication_id"])
        self.assertTrue(manifest)
        self.assertEqual(self.pending(), events)

    def test_corrupt_source_record_or_receipt_never_hides_another_item(self):
        a, b = self.block("a"), self.block("b")
        self.poll()
        context = self.context()
        entries = {e["work_item"]: entry for e, entry in zip(context.wait_events, context.wait_manifests["ci"])}
        shared = ci_waits.shared_store(self.store)
        record = self.store.root / shared.record_name(entries[a["id"]].record_id)
        source = ci_waits._path(self.store, a)
        raw = record.read_bytes()
        record.write_bytes(b'not json')
        self.assertEqual([e["work_item"] for e in self.pending()], [b["id"]])
        with self.assertRaisesRegex(Denied, ack_handle(context, entries[a["id"]].ack_token)):
            context._op_finish({"outcome": "wait", "summary": "CI handled", "state": "Next step",
                                "ack_events": [entry.ack_token for entry in entries.values()]})
        self.assertIsNone(context.finished)
        self.assertEqual(record.read_bytes(), b'not json')
        record.write_bytes(raw)
        receipt = self.store.root / shared._receipt_name("worker", entries[a["id"]].record_id)
        receipt.parent.mkdir(parents=True, exist_ok=True)
        for broken in (b'not json', canonical({"role": "reviewer"})):
            receipt.write_bytes(broken)
            self.assertEqual([e["work_item"] for e in self.pending()], [b["id"]])
            with self.assertRaises(Denied):
                self.complete(context, [entries[a["id"]].ack_token])
            self.assertEqual(receipt.read_bytes(), broken)
        receipt.unlink()
        # A corrupt source record suppresses new delivery, but the exact
        # envelope frozen in this unit remains acknowledgeable.
        raw_source = source.read_bytes()
        source.write_bytes(b'not json')
        self.assertEqual([e["work_item"] for e in self.pending()], [b["id"]])
        self.complete(context, [entries[a["id"]].ack_token])
        self.assertTrue(shared.received("worker", entries[a["id"]].record_id,
                                        entries[a["id"]].record_digest))
        self.assertEqual(source.read_bytes(), b'not json')
        source.write_bytes(raw_source)
        self.complete(context, [entries[b["id"]].ack_token])
        self.assertEqual(self.pending(), [])

    def test_status_is_holder_only_readonly_bounded_and_surfaces_corrupt_receipts(self):
        item = self.block()
        self.poll()
        context = self.context()
        entry = context.wait_manifests["ci"][0]
        shared = ci_waits.shared_store(self.store)
        path = self.store.root / shared._receipt_name("worker", entry.record_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'not json')
        def status(role="worker"):
            return ci_waits.status_diagnostics(self.store, role, self.receipt, {"checks": self.rows()})
        with patch.object(shared_records, "atomic_write", side_effect=AssertionError("write")), \
             patch.object(ci_waits, "sync_dir", side_effect=AssertionError("sync")):
            result = status()
            self.assertIsNone(status("reviewer"))
        self.assertEqual(result["items"][0]["acknowledgement"], "corrupt")
        self.assertLessEqual(len(result["observed_checks"]), ci_waits.MAX_DIAGNOSTIC_ROWS)
        path.write_bytes(b'x' * (shared_records.RECEIPT_BYTES + 1))
        with self.assertRaises(LimitExceeded):
            status()
        path.unlink()
        try:
            path.symlink_to(ci_waits._path(self.store, item))
        except (OSError, NotImplementedError):
            pass
        else:
            with self.assertRaises((Denied, OSError)):
                status()
            path.unlink()
        self.assertNotIn("acknowledgement", status()["items"][0])
        self.assertEqual(len(self.pending()), 1)

    def test_eligibility_and_receipts_are_filtered_before_count_bound(self):
        items = [self.block(str(i)) for i in range(12)]
        for _ in range(6):
            self.poll()
        context = self.context()
        self.assertEqual(len(context.wait_events), 10)
        self.complete(context, [e["ack_token"] for e in context.wait_events])
        remaining = self.pending(limit=1)
        self.assertEqual(len(remaining), 1)
        self.assertNotIn(remaining[0]["work_item"], [e["work_item"] for e in context.wait_events])
        current = self.store.get(remaining[0]["work_item"])
        opened = self.store.transition(current["id"], expected_rev=2, status="open", actor="worker",
                                       reason="receipt_route_terminal: resume CI review")
        self.store.transition(opened["id"], expected_rev=opened["rev"], status="doing", actor="worker")
        self.assertEqual(len(self.pending(limit=1)), 1)
        for limit in (0, 101, True):
            with self.assertRaises(Denied):
                self.pending(limit=limit)
        self.assertEqual(len(items), 12)

    def test_unicode_page_measurement_uses_prompt_serialization(self):
        names = [str(i).zfill(2) + "😀" * 4 for i in range(64)]
        for i in range(4):
            self.block(str(i), wait={**self.wait, "checks": names})
        rows = [{"check": c, "state": "failure", "sha": SHA, "run": "😀" * 128} for c in names]
        self.poll(rows)
        self.poll(rows)
        context = self.context()
        # Four non-ASCII rows exceed the old 128 KiB aggregate but fit the
        # existing generic 1 MiB frame; JSON prompt escaping is measured exactly.
        self.assertEqual(len(context.wait_events), 4)
        self.assertGreater(len(canonical(context.wait_events)), PREVIEW_BYTES)
        self.assertLessEqual(shared_records.wait_page_bytes(context.wait_events), MAX_FRAME)
        # Prompt-accurate bound, not canonical list framing.
        self.assertLessEqual(
            len(json.dumps({"wait_events": context.wait_events}, ensure_ascii=True).encode()),
            MAX_FRAME)
        self.complete(context, [e["ack_token"] for e in context.wait_events])
        replay, _ = self.page()
        self.assertEqual(len(replay) + len(context.wait_events), 4)
        self.assertLessEqual(shared_records.wait_page_bytes(replay), MAX_FRAME)

    def test_ten_large_rows_fit_generic_frame_without_smaller_aggregate_cap(self):
        # Ten ~25 KiB valid rows exceed 128 KiB in aggregate while fitting the
        # existing generic 1 MiB frame: no smaller aggregate cap may cut them.
        names = [str(i).zfill(2) + "a" * 4 for i in range(64)]
        for i in range(10):
            self.block(str(i), wait={**self.wait, "checks": names})
        rows = [{"check": c, "state": "failure", "sha": SHA, "run": "r" * 128} for c in names]
        for _ in range(5):
            self.poll(rows)
        context = self.context()
        self.assertEqual(len(context.wait_events), 10)
        self.assertGreater(len(canonical(context.wait_events)), PREVIEW_BYTES)
        self.assertLessEqual(shared_records.wait_page_bytes(context.wait_events), MAX_FRAME)
        self.assertLessEqual(
            len(json.dumps({"wait_events": context.wait_events}, ensure_ascii=True).encode()),
            MAX_FRAME)
        # Per-source evidence stays bounded at 128 KiB each.
        for event in context.wait_events:
            payload = {k: v for k, v in event.items()
                       if k not in ("record_id", "record_digest", "ack_token")}
            self.assertLessEqual(len(canonical(payload)), PREVIEW_BYTES)
        # All ten fit as a contiguous oldest-first page under the generic bound.
        self.complete(context, [e["ack_token"] for e in context.wait_events])
        self.assertEqual(self.pending(), [])
        self.assertEqual(len(self.receipts()), 10)

    def test_partial_record_and_receipt_writes_replay_after_restart(self):
        for i in range(2):
            self.block(str(i))
        self.poll()
        original = shared_records.atomic_write
        writes = 0
        def fail_second(path, raw, **kwargs):
            nonlocal writes
            writes += 1
            if writes == 2:
                raise OSError("interrupted create")
            return original(path, raw, **kwargs)
        with patch.object(shared_records, "atomic_write", side_effect=fail_second):
            with self.assertRaises(OSError):
                self.page()
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        context = self.context()
        self.assertEqual(len(context.wait_events), 2)
        writes = 0
        tokens = [e["ack_token"] for e in context.wait_events]
        with patch.object(shared_records, "atomic_write", side_effect=fail_second):
            with self.assertRaises(OSError):
                self.complete(context, tokens)
        self.assertEqual(len(self.pending()), 1)
        self.complete(context, tokens)
        self.assertEqual(self.pending(), [])
        self.assertEqual(len(self.receipts()), 2)

    def test_post_rename_failure_replays_without_repair(self):
        self.block()
        self.poll()
        original = shared_records.atomic_write
        def fail_after(path, raw, **kwargs):
            original(path, raw, **kwargs)
            raise OSError("post rename failure")
        with patch.object(shared_records, "atomic_write", side_effect=fail_after):
            with self.assertRaises(OSError):
                self.page()
        context = self.context()
        with patch.object(shared_records, "atomic_write", side_effect=fail_after):
            with self.assertRaises(OSError):
                self.complete(context, [context.wait_events[0]["ack_token"]])
        before = [path.read_bytes() for path in self.receipts()]
        self.complete(context, [context.wait_events[0]["ack_token"]])
        self.assertEqual([path.read_bytes() for path in self.receipts()], before)
        self.assertEqual(self.pending(), [])

    def test_backup_restore_retains_records_receipts_and_unselected_replay(self):
        self.block("a")
        self.block("b")
        self.poll()
        context = self.context()
        self.complete(context, [context.wait_events[0]["ack_token"]])
        self.project.set_control(paused=True)
        archive = self.root / "shared-backup.tar.gz"
        backup(self.project, archive)
        restore(self.config, "restored", archive)
        restored = Project(self.config, "restored", read_only=True)
        self.assertEqual(ci_waits.pending(restored.work_items, "worker"), self.pending())
        shared = ci_waits.shared_store(restored.work_items)
        for entry in context.wait_manifests["ci"]:
            self.assertEqual(shared.get(entry.record_id), ci_waits.shared_store(self.store).get(entry.record_id))
        first = context.wait_manifests["ci"][0]
        self.assertTrue(shared.received("worker", first.record_id, first.record_digest))

    def test_completion_gates_and_unselected_rows_write_no_receipts(self):
        self.block()
        self.poll()
        context = self.context()
        tokens = [context.wait_events[0]["ack_token"]]
        self.complete(context, tokens, outcome="bounded", bound="requests")
        context.bound_hit = "requests"
        self.complete(context, tokens)
        context.bound_hit = None
        self.complete(context, tokens, wait_for_check="another-check")
        self.complete(context, [])
        self.assertEqual(self.receipts(), [])
        self.assertEqual(len(self.pending()), 1)

    def test_default_explicit_receipts_successful_selection_and_prompt_contract(self):
        item = self.block(actor="reviewer")
        self.poll()
        engine = Engine(self.config, driver=ScriptDriver())
        for _ in range(2):
            result = engine.run(self.project, "reviewer")
            self.assertEqual(result["status"], "completed")
            self.assertEqual(len(self.pending("reviewer")), 1)
            context, prompt, _ = engine.driver.calls[-1]
            for opening in (prompt, prompt_delta_for(context)):
                self.assertEqual(json.loads(opening)["wait_delivery"],
                                 {"sources": ["ci"], "trust": "external-untrusted"})
        self.assertEqual(self.receipts(), [])
        def selected(context, prompt, profile):
            event = json.loads(prompt)["wait_events"][0]
            context.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "CI inspected", "state": "Next step",
                                      "ack_events": [event["ack_handle"]]})
            self.assertEqual(self.receipts(), [])  # intent alone is not completion
        engine.driver = ScriptDriver(selected)
        result = engine.run(self.project, "reviewer")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(self.pending("reviewer"), [])
        self.assertEqual(len(self.receipts()), 1)
        self.assertEqual(self.store.get(item["id"]), item)
        self.assertFalse(_role_events_due(self.project, "reviewer"))
        self.assertEqual(engine.run(self.project, "reviewer").get("skipped"), "unchanged")

    def test_wait_openings_report_only_frozen_sources_and_evidence(self):
        empty = self.context()
        self.block()
        self.poll()
        mixed = self.context()
        self.assertIn("ack_token", mixed.wait_events[0])
        # Only manifest presence matters to the source indicator.
        mixed.wait_manifests["proposal"] = (object(),)
        for render in (prompt_for, prompt_delta_for):
            self.assertNotIn("wait_delivery", json.loads(render(empty)))
            opening = json.loads(render(mixed))
            expected = [{**row, "ack_handle": ack_handle(mixed, row["ack_token"])}
                        for row in mixed.wait_events]
            self.assertEqual(opening["wait_events"], expected)
            self.assertEqual(opening["wait_delivery"],
                             {"sources": ["ci", "proposal"], "trust": "external-untrusted"})
            self.assertNotIn("ci_wait_delivery", opening)
            self.assertNotIn("proposal_wait_delivery", opening)
            self.assertNotIn("finish.ack_events", json.dumps(opening))

    def test_finish_and_policy_match_explicit_wait_receipts(self):
        policy = (_Path(__file__).resolve().parents[1] / "policies/shared.md").read_text(
            encoding="utf-8")
        self.assertIn("always carry identity-bound `ack_token`s", policy)
        self.assertIn("Finishing alone never handles CI rows", policy)
        self.assertIn("same-unit waiter revision/holder/wait change", policy)
        self.assertIn("older hosts may", policy)
        self.assertIn("reject a post-transition token", policy)
        self.assertIn("before changing that item", policy)
        self.assertIn("transition, use a supported continuation handoff", policy)
        root = _Path(__file__).resolve().parents[1]
        scheduling = (root / "docs/scheduling.md").read_text(encoding="utf-8")
        self.assertIn("does not invalidate acknowledgement of an event already delivered", scheduling)
        self.assertIn("current source eligibility is required for every new delivery", scheduling)
        self.assertNotIn("finish boundary additionally rejects a CI token", scheduling)
        operations = " ".join(
            (root / "docs/operations.md").read_text(encoding="utf-8").split())
        self.assertIn("frozen role/token/record-digest manifest", operations)
        self.assertIn("even if the waiter's revision, holder or wait changes", operations)
        self.assertIn("current source eligibility gates every new delivery", operations)
        self.assertIn("not an installed-host guarantee", operations)
        self.assertIn("acknowledge a handled token in a successful finish before changing the waiter", operations)
        self.assertNotIn("changing either before finish makes the token stale", operations)
        finish_text = TOOL_DEFINITIONS["finish"][0]
        self.assertEqual(finish_text.count("ack_events"), 1)
        self.assertIn("unique ack_tokens delivered to this role in this unit", finish_text)
        self.assertIn("Omitted events stay pending", finish_text)
        self.assertIn("CI/proposal waits: success records receipts only for selected tokens", finish_text)
        self.assertIn("frozen record digests, not later item changes", finish_text)
        self.assertIn("recheck blocked revision, holder and publication evidence or exact merge", finish_text)
        self.assertIn("snapshot_relation is exact or strict_descendant (names observed_snapshot)", finish_text)
        self.assertNotIn("ack_events", TOOL_DEFINITIONS["work_items_transition"][0])

    def test_failed_model_run_cannot_acknowledge(self):
        self.block(actor="reviewer")
        self.poll()
        def failed(context, prompt, profile):
            raise OSError("driver failed before completion")
        with self.assertRaisesRegex(OSError, "driver failed"):
            Engine(self.config, driver=ScriptDriver(failed)).run(self.project, "reviewer")
        self.assertEqual(len(self.pending("reviewer")), 1)
        self.assertEqual(self.receipts(), [])

    def test_source_change_after_finish_intent_prevents_completion_receipt(self):
        item = self.block(actor="reviewer")
        self.poll()
        def changed(context, prompt, profile):
            event = json.loads(prompt)["wait_events"][0]
            context.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "CI inspected", "state": "Next step",
                                      "ack_events": [event["ack_token"]]})
            opened = self.store.transition(item["id"], expected_rev=2, status="open", actor="worker",
                                           reason="receipt_route_terminal: source changed after finish intent")
            self.store.transition(opened["id"], expected_rev=opened["rev"], status="doing", actor="worker")
        result = Engine(self.config, driver=ScriptDriver(changed)).run(self.project, "reviewer")
        self.assertEqual(result["status"], "completed")
        self.assertEqual(self.receipts(), [])
        self.assertEqual(self.pending("reviewer"), [])  # retained evidence is not source eligibility

    def test_noncanonical_equal_values_cannot_change_projected_identity(self):
        self.block()
        self.poll()
        context = self.context()
        entry = context.wait_manifests["ci"][0]
        shared = ci_waits.shared_store(self.store)
        path = self.store.root / shared.record_name(entry.record_id)
        record = json.loads(path.read_bytes())
        record["subject"]["rev"] = float(record["subject"]["rev"])
        path.write_bytes(canonical(record))
        self.assertEqual(self.page(), ([], ()))
        with self.assertRaises(Denied):
            self.complete(context, [entry.ack_token])
        self.assertEqual(self.receipts(), [])


class PublicationNoticeTests(CiWaitFixture):
    """Replay-level delivery of an exact, non-terminal publication record."""

    def setUp(self):
        super().setUp()
        self.configure()

    def configure(self, **changes):
        self.config = dataclasses.replace(self.config, vcs={**self.config.vcs,
            "ci_branch": "published", **changes})
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.snapshot = self.project.snapshots.get()
        self.wait = {"kind": "publication_ci", "snapshot_id": self.snapshot["id"],
                     "checks": ["unit", "lint"]}

    def block(self, key="item", actor="worker", wait=None):
        return super().block(key=key, actor=actor, wait=self.wait if wait is None else wait)

    def publish(self, **kwargs):
        return self.receipt_for(**kwargs)

    def readiness(self):
        state = ci_waits.readiness_init(self.store, "worker", limit=10)
        for item in self.store.current_items(statuses=("blocked", "doing")):
            ci_waits.readiness_feed(state, self.store, item)
        return ci_waits.readiness_events(state)

    def notices(self, events):
        return [event for event in events if event["kind"] == "publication_recorded"]

    def context(self):
        context = self.reader(capabilities=("finish", "vcs_read", "work_items_read"))
        context.role = self.config.roles["worker"]
        context.wait_events, context.wait_manifests["ci"] = ci_waits.delivery(self.store, "worker")
        return context

    def complete(self, context, tokens=None):
        args = {"outcome": "wait", "summary": "Handled publication notice", "state": "Next step."}
        if tokens is not None:
            args["ack_events"] = tokens
        work_wait_results.complete(context, "ci", args)

    def receipts(self):
        return list((self.project.root / "shared-record-receipts").rglob("*.json"))

    def pending(self):
        return ci_waits.pending(self.store, "worker")

    def liveness(self):
        return open_pages.blocked_liveness(self.store)["items"][0]

    def test_request_only_publication_wakes_once_and_does_not_close_the_wait(self):
        self.configure()
        item = self.block()
        snapshot = self.project.snapshots.get()
        self.assertFalse(_role_events_due(self.project, "worker"))
        receipt = self.publish()
        self.assertFalse(_role_events_due(self.project, "worker"))
        with (patch("mizu_development.ci_waits.poll", side_effect=AssertionError("read-only probe")),
              patch("mizu_development.ci_waits.sync_dir", side_effect=AssertionError("read-only probe")),
              patch.object(shared_records.SharedRecords, "put",
                           side_effect=AssertionError("read-only probe"))):
            events = self.readiness()
        notice, = self.notices(events)
        self.assertEqual({key: notice[key] for key in
                          ("kind", "trust", "work_item", "rev", "holder", "snapshot_id",
                           "code_digest", "publication_id", "branch", "sha")},
                         {"kind": "publication_recorded", "trust": "publication-record",
                          "work_item": item["id"], "rev": item["rev"], "holder": "worker",
                          "snapshot_id": item["wait"]["snapshot_id"],
                          "code_digest": item["wait"]["code_digest"],
                          "publication_id": receipt["publication_id"], "branch": "published",
                          "sha": SHA})
        self.assertEqual(notice["wait_digest"], digest(canonical(item["wait"])))
        self.assertNotIn("conclusion", notice)  # no pass/fail verdict
        self.assertFalse(ci_waits._path(self.store, item).exists())
        self.assertFalse((self.project.root / "shared-records").exists())
        self.assertEqual(self.liveness()["state"], "pending")
        self.assertEqual(self.store.get(item["id"]), item)
        self.assertEqual(open_pages.page_ready(self.store, role_name="worker")["total"], 0)

        context = self.context()
        token = context.wait_events[0]["ack_token"]
        self.assertEqual(context.wait_events[0]["record_id"].split(":")[-1],
                         "publication-delivered-v1")
        self.complete(context, [token])
        self.assertEqual(self.pending(), [])
        self.assertFalse(_role_events_due(self.project, "worker"))
        self.assertEqual(len(self.receipts()), 1)
        self.assertEqual(self.store.get(item["id"]), item)
        self.assertEqual(self.liveness()["state"], "pending")

        # Only a terminal CI result closes the wait, under a distinct identity.
        self.poll()
        self.assertEqual(self.liveness()["state"], "terminal")
        terminal, = [event for event in self.pending() if event["kind"] == "ci"]
        self.assertNotEqual(terminal["record_id"], context.wait_events[0]["record_id"])

    def test_push_triggered_publication_needs_no_ci_request(self):
        item = self.block()
        receipt = self.publish()
        events = self.notices(self.readiness())
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["publication_id"], receipt["publication_id"])
        self.assertEqual(events[0]["sha"], SHA)
        self.assertFalse(ci_waits._path(self.store, item).exists())
        self.assertFalse((self.project.root / "waits").exists())
        self.assertEqual(self.liveness()["state"], "pending")
        self.assertEqual([event["kind"] for event in self.pending()], ["publication_recorded"])
        from mizu_development.work_wait_results import mirror_pending
        mirror_pending(self.project)
        self.assertTrue(should_run(self.project, self.project.snapshots.get(), "worker"))

    def test_legacy_shared_notice_does_not_wake_worker_runtime(self):
        receipt = self.publish()
        item = self.block()
        events, manifest = ci_waits.delivery(self.store, "worker")
        self.assertEqual([event["kind"] for event in events], ["publication_recorded"])
        self.assertEqual(events[0]["publication_id"], receipt["publication_id"])
        self.assertTrue(manifest)

        invoked = []
        engine = Engine(self.config, driver=ScriptDriver(lambda *_: invoked.append(True)))
        result = engine.run(self.project, "worker", event_trigger=True)
        self.assertEqual(result.get("skipped"), "no-event")
        self.assertEqual(invoked, [])
        self.assertEqual(self.store.get(item["id"]), item)

    def test_wrong_branch_digest_ambiguity_or_missing_receipt_produce_no_notice(self):
        item = self.block()
        self.assertIsNone(ci_waits.publication_notice(self.store, item))
        self.assertEqual(self.readiness(), [])
        self.publish(branch="other", source="e" * 40)
        self.assertIsNone(ci_waits.publication_notice(self.store, item))
        child = self.descendant("other digest")
        self.publish(code_digest=child["code_digest"], source="f" * 40, sha="1" * 40)
        self.assertIsNone(ci_waits.publication_notice(self.store, item))
        self.assertEqual(self.readiness(), [])
        # Two distinct receipts for the pinned exact key are ambiguous.
        self.publish(source="a" * 40)
        self.publish(source="b" * 40)
        self.assertIsNone(ci_waits.publication_notice(self.store, item))
        self.assertEqual(self.readiness(), [])
        for path in (self.project.root / "evidence" / "publications").iterdir():
            if path.is_file():
                path.unlink()
        self.assertIsNone(ci_waits.publication_notice(self.store, item))
        self.assertEqual(self.readiness(), [])

    def _declare_outcomes(self):
        self.file.write_text(self.file.read_text() + DECLARATION)
        loaded = load(self.file)
        self.config = dataclasses.replace(self.config, record_kinds=loaded.record_kinds,
                                          vcs={**self.config.vcs, "ci_branch": "published"})
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.snapshot = self.project.snapshots.get()
        self.wait = {"kind": "publication_ci", "snapshot_id": self.snapshot["id"],
                     "checks": ["unit", "lint"]}

    def _frozen_notice_then_outcome(self, payload):
        self._declare_outcomes()
        receipt = self.publish()
        item = self.block()
        context = self.context()
        token, = [event["ack_token"] for event in context.wait_events
                  if event["kind"] == "publication_recorded"]
        subject = {key: item["wait"][key] for key in ("snapshot_id", "code_digest")}
        publisher.write_publisher(self.project, kind=KIND, subject=subject, payload=payload)
        self.assertIsNone(ci_waits.publication_notice(self.store, item))
        self.complete(context, [token])
        self.assertEqual([event["kind"] for event in self.pending()], ["publication_outcome"])
        self.assertEqual(len(self.receipts()), 1)

        outcome = self.context()
        self.complete(outcome, [outcome.wait_events[0]["ack_token"]])
        self.store.transition(item["id"], expected_rev=item["rev"], status="open",
                              actor="worker", reason="receipt_route_terminal: publisher outcome")
        self.assertEqual(self.receipts(), [])
        self.assertEqual(publisher.publication_result(self.store, item)["outcome"], payload)

    def test_refused_publisher_outcome_suppresses_new_notice_and_delivers_outcome(self):
        self._frozen_notice_then_outcome(
            {"outcome": "refused", "reason": "Approval was refused"})

    def test_superseded_publisher_outcome_suppresses_new_notice_and_delivers_outcome(self):
        child = self.descendant("newer candidate", publish=False)

        def payload():
            return {"outcome": "superseded", "replacement": {
                "snapshot_id": child["id"], "code_digest": child["code_digest"]}}

        self._frozen_notice_then_outcome(payload())

    def test_notice_ack_replay_is_exact_and_foreign_tokens_refuse(self):
        self.publish()
        item = self.block()
        context = self.context()
        token = context.wait_events[0]["ack_token"]
        args = {"outcome": "wait", "summary": "Noted", "state": "Next step"}
        for tokens in (["f" * 64], [token, token], [token[:-1] + ("0" if token[-1] != "0" else "1")]):
            with self.subTest(tokens=tokens), self.assertRaises(Denied):
                context._op_finish({**args, "ack_events": tokens})
            self.assertIsNone(context.finished)
        role = context.role
        context.role = self.config.roles["reviewer"]
        with self.assertRaises(Denied):
            context._op_finish({**args, "ack_events": [token]})
        context.role = role
        self.complete(context, [token])
        self.complete(context, [token])  # exact replay, no duplicate receipt
        self.assertEqual(len(self.receipts()), 1)
        self.assertEqual(self.pending(), [])

        opened = self.store.transition(item["id"], expected_rev=item["rev"], status="open",
                                       actor="reviewer", reason="Changed holder and revision")
        doing = self.store.transition(opened["id"], expected_rev=opened["rev"], status="doing",
                                      actor="reviewer")
        blocked = self.store.transition(doing["id"], expected_rev=doing["rev"], status="blocked",
                                        actor="reviewer", wait=self.wait)
        fresh = self.reader(capabilities=("finish", "vcs_read", "work_items_read"))
        fresh.role = self.config.roles["reviewer"]
        fresh.wait_events, fresh.wait_manifests["ci"] = ci_waits.delivery(self.store, "reviewer")
        fresh_event, = fresh.wait_events
        self.assertEqual(fresh_event["rev"], blocked["rev"])
        self.assertNotEqual(fresh_event["ack_token"], token)
        with self.assertRaises(Denied):
            work_wait_results.validate_selection(fresh, "ci", [token])
        with self.assertRaises(Denied):
            work_wait_results.validate_selection(context, "ci", [fresh_event["ack_token"]])
        self.assertEqual(self.receipts(), [])  # the old revision has no live manifest
        self.complete(fresh, [fresh_event["ack_token"]])
        self.assertEqual(len(self.receipts()), 1)

    def test_changed_receipt_prevents_new_notice_but_not_frozen_ack(self):
        self.publish()
        item = self.block()
        context = self.context()
        token = context.wait_events[0]["ack_token"]
        self.publish(source="e" * 40)  # a second exact receipt makes the key ambiguous
        self.assertIsNone(ci_waits.publication_notice(self.store, item))
        self.complete(context, [token])
        self.assertEqual(len(self.receipts()), 1)
        self.assertEqual(self.pending(), [])

    def test_later_terminal_ci_result_does_not_invalidate_the_notice_ack(self):
        self.publish()
        item = self.block()
        context = self.context()
        notice_token = context.wait_events[0]["ack_token"]
        self.poll()  # terminal CI evidence arrives after the notice was frozen
        self.assertEqual([event["kind"] for event in self.pending()],
                         ["publication_recorded", "ci"])  # notice first, distinct identities
        self.complete(context, [notice_token])
        self.assertEqual(len(self.receipts()), 1)
        self.assertEqual(self.store.get(item["id"]), item)
        self.assertEqual(self.liveness()["state"], "terminal")
        terminal, = [event for event in self.pending() if event["kind"] == "ci"]
        self.complete(self.context(), [terminal["ack_token"]])
        self.assertEqual(self.pending(), [])
        self.assertEqual(len(self.receipts()), 2)
