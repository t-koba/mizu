"""Versioned completion contracts: inline attachments and immutable replay."""
import dataclasses
import json
from unittest.mock import Mock, patch

from support import HOLDER_ATTESTATION, VERIFIED_SNAPSHOT
from support import Fixture, bind_delivery, corrupt_history_record, forget_ledger
from mizu import acceptance, storage
from mizu_development import closed_pages, lifecycle, notices
from mizu_development.completion import MAX_EVIDENCE_BYTES
from mizu.config import load
from mizu.errors import Denied
from mizu.fs import canonical, lock
from mizu.protocol import tool_definitions
from mizu.project import Project
from mizu.work_items import HISTORY_QUEUE, _HISTORY_MAX_DECL


class CompletionContractTests(Fixture):
    def configure(self, **kwargs):
        base = self.config.completion_evidence
        self.config = dataclasses.replace(self.config, completion_evidence=dataclasses.replace(base, **kwargs))
        self.project = Project(self.config, self.project.name)

    def configure_writer(self, writer="work_action"):
        self.config = dataclasses.replace(self.config, work_writer=writer)
        self.project = Project(self.config, self.project.name)

    def item(self):
        return self.project.work_items.create(actor="reviewer", idempotency_key="completion",
            title="Complete with recorded evidence")["record"]["work_item"]

    def change(self, item, status, actor="worker", **kwargs):
        return self.project.work_items.transition(item["id"], expected_rev=item["rev"],
                                                  status=status, actor=actor, **kwargs)

    def attested(self):
        self.configure(by_role={"worker": HOLDER_ATTESTATION})
        doing = self.change(self.item(), "doing")
        done = self.change(doing, "done", evidence={"statement": "Checked the requested result",
                         "checks": [True, None, 3.5, {"name": "local"}], "note": "  preserved 日本語  "})
        return doing, done

    def test_role_override_closes_without_snapshot_and_preserves_attachment(self):
        self.configure(by_role={"worker": HOLDER_ATTESTATION})
        doing = self.change(self.item(), "doing")
        evidence = {"statement": "Reviewed the result", "other": [None, False, {"value": 2.5}]}
        store = self.project.work_items
        store.effective_verification_projection = Mock(side_effect=AssertionError("No verification callback"))
        with patch.object(store.snapshots, "get", side_effect=AssertionError("No snapshot")), \
             patch.object(store.snapshots, "binding", side_effect=AssertionError("No snapshot")):
            done = self.change(doing, "done", evidence=evidence)
            view = store.explain(done["id"])
            self.assertEqual(view["item"], done)
            self.assertEqual(view["history"][-1], done)
            self.assertEqual(store.get(done["id"]), done)
            self.assertEqual(closed_pages.page_readonly(store, limit=10)["items"][0]["completion_policy"], HOLDER_ATTESTATION)
        self.assertEqual(done["completion_policy"], HOLDER_ATTESTATION)
        self.assertEqual(done["completion_evidence"], evidence)
        for key in ("snapshot_id", "verification", "delivered_tree", "verification_scope"):
            self.assertIsNone(done[key])
        store.effective_verification_projection.assert_not_called()

    def test_default_and_other_roles_remain_strict(self):
        for overrides in ({}, {"worker": HOLDER_ATTESTATION}):
            self.configure(by_role=overrides)
            item = self.item()
            with self.assertRaisesRegex(Denied, "verified_snapshot_v1:.*prior exact snapshot"):
                self.change(item, "done", actor="reviewer")
            with self.assertRaisesRegex(Denied, "verified_snapshot_v1: inline evidence is not accepted"):
                self.change(item, "done", actor="reviewer", evidence={"statement": "Not authorized by policy"})

    def test_attestation_requires_holder_statement_and_null_snapshot(self):
        self.configure(default=HOLDER_ATTESTATION)
        item = self.item()
        evidence = {"statement": "Checked"}
        with self.assertRaisesRegex(Denied, "holder_attestation_v1:.*current holder"):
            self.change(item, "done", evidence=evidence)
        doing = self.change(item, "doing")
        for bad in (None, {}, {"statement": "  "}, {"statement": 1}, []):
            with self.subTest(bad=bad), self.assertRaisesRegex(Denied, "holder_attestation_v1: evidence"):
                self.change(doing, "done", evidence=bad)
        with self.assertRaisesRegex(Denied, "holder_attestation_v1:.*current holder"):
            self.change(doing, "done", actor="reviewer", evidence=evidence)
        with self.assertRaisesRegex(Denied, "holder_attestation_v1:.*must be null"):
            self.change(doing, "done", snapshot_id="a" * 64, evidence=evidence)
        with self.assertRaisesRegex(Denied, "holder_attestation_v1:.*only for done"):
            self.change(doing, "open", evidence=evidence)
        self.assertEqual(self.project.work_items.get(item["id"]), doing)

    def test_attestation_correction_requires_reason_and_records_responsibility(self):
        self.configure(by_role={"worker": HOLDER_ATTESTATION})
        dropped = self.change(self.item(), "dropped", actor="reviewer", reason="Superseded")
        evidence = {"statement": "Confirmed completion instead"}
        with self.assertRaisesRegex(Denied, "holder_attestation_v1:.*nonempty reason"):
            self.change(dropped, "done", evidence=evidence)
        done = self.change(dropped, "done", reason="Correct the disposition", evidence=evidence)
        self.assertEqual(done["actor"], "worker")
        self.assertIsNone(done["holder"])
        self.assertEqual(self.project.work_items.explain(done["id"])["history"][-2], dropped)
        self.assert_replay_accepted({**done, "reason": None})

    def assert_replay_denied(self, record):
        corrupt_history_record(self.project, record["id"], record["rev"], record=record)
        with self.assertRaises(Denied):
            self.project.work_items.get(record["id"])

    def assert_replay_accepted(self, record):
        corrupt_history_record(self.project, record["id"], record["rev"], record=record)
        self.assertEqual(self.project.work_items.get(record["id"]), record)

    def test_replay_checks_format_not_completion_policy(self):
        _, done = self.attested()
        for changes in ({"completion_policy": ""},
                        {"completion_policy": "UNKNOWN"},
                        {"completion_policy": "x" * 65},
                        {"completion_policy": None},
                        {"completion_policy": 123},
                        {"completion_evidence": []},
                        {"snapshot_id": "a" * 64}, {"verification": {}},
                        {"delivered_tree": "b" * 64}, {"verification_scope": "c" * 64},
                        {"status": "open"}, {"status": "dropped"}):
            with self.subTest(changes=changes):
                self.assert_replay_denied({**done, **changes})
        rule = done["completion_rule"]
        for value in ({}, [], dict(rule, unexpected=True), dict(rule, case="dropped"), dict(rule, require_holder=1),
                      dict(rule, required_keys=["a", "a"]),
                      dict(rule, maximum_evidence_bytes=True), dict(rule, extra=False)):
            with self.subTest(value=value):
                self.assert_replay_denied(dict(done, completion_rule=value))
        for key in ("completion_policy", "completion_evidence", "completion_rule"):
            tampered = dict(done)
            del tampered[key]
            self.assert_replay_denied(tampered)
        for changes in ({"completion_rule": dict(rule, require_retained=True)},
                        {"completion_rule": None}, {"completion_policy": "unknown_v1"},
                        {"completion_policy": VERIFIED_SNAPSHOT},
                        {"completion_evidence": {"statement": " "}},
                        {"completion_evidence": None},
                        {"completion_evidence": {"note": "retired without statement"}},
                        {"actor": "reviewer"}):
            with self.subTest(changes=changes):
                self.assert_replay_accepted({**done, **changes})

    def test_replay_uses_recorded_contract_not_new_policy_or_smaller_budget(self):
        _, done = self.attested()
        self.configure(maximum_evidence_bytes=1)
        forget_ledger(self.project.root)
        self.assertEqual(self.project.work_items.get(done["id"]), done)
        self.assertEqual(self.project.work_items.explain(done["id"])["history"][-1], done)
        self.project.work_items.audit()
        report = storage.audit(self.project)
        self.assertEqual(report["work_item_events_skipped"], 0)
        self.assertEqual(report["references"]["work_item_snapshots"], 0)
        # Dropping the derived ledger changes its generation; the settings
        # refresh re-pins the event index before the read.
        self.project.refresh_settings()
        closed = closed_pages.page(self.project.work_items, status="done", limit=10, cursor=None)
        self.assertEqual(closed["items"][0]["id"], done["id"])
        self.assertEqual(closed["items"][0]["completion_policy"], HOLDER_ATTESTATION)
        self.assertEqual(closed["items"][0]["completion_rule"], done["completion_rule"])
        self.assertIsNone(closed["items"][0].get("verification"))

    def test_canonical_byte_budget_depth_and_finite_json(self):
        evidence = {"statement": "é" * 20}
        size = len(canonical(evidence))
        self.configure(default=HOLDER_ATTESTATION, maximum_evidence_bytes=size - 1)
        doing = self.change(self.item(), "doing")
        with self.assertRaisesRegex(Denied, "holder_attestation_v1: evidence exceeds"):
            self.change(doing, "done", evidence=evidence)
        nested = []
        for _ in range(33):
            nested = [nested]
        cycle = []
        cycle.append(cycle)
        for invalid in ({"statement": "Checked", "x": nested},
                        {"statement": "Checked", "x": cycle},
                        {"statement": "Checked", "x": float("nan")},
                        {"statement": "Checked", "x": float("inf")},
                        {"statement": "Checked", "x": (1, 2)},
                        {"statement": "Checked", 1: "not a JSON key"}):
            with self.assertRaisesRegex(Denied, "holder_attestation_v1: evidence must be finite JSON"):
                self.change(doing, "done", evidence=invalid)
        self.configure(default=HOLDER_ATTESTATION, maximum_evidence_bytes=size)
        done = self.change(doing, "done", evidence=evidence)
        oversized = {**done, "completion_evidence": {"statement": "x" * MAX_EVIDENCE_BYTES}}
        self.assert_replay_denied(oversized)
        self.assert_replay_denied({**done, "completion_evidence": {"statement": "Checked", "x": nested}})
        # Nonfinite JSON must fail closed even before contract replay.
        invalid = {**done, "completion_evidence": {"statement": "Checked", "x": float("nan")}}
        corrupt_history_record(self.project, done["id"], done["rev"], raw=json.dumps(invalid))
        with self.assertRaises(Denied):
            self.project.work_items.get(done["id"])

    def test_inherited_delivery_remains_history_not_completion_proof(self):
        self.configure(by_role={"worker": HOLDER_ATTESTATION})
        item = self.item()
        snapshot = self.project.snapshots.get()  # Deliberately no passing verification.
        binding = bind_delivery(self.project, item["id"], snapshot["id"])
        with patch.object(self.project.work_items, "effective_verification_projection",
                          side_effect=AssertionError("Attestation must not select verification")):
            done = self.change(binding, "done", evidence={"statement": "Manual check"})
            with patch.object(self.project.snapshots, "binding", wraps=self.project.snapshots.binding) as manifest:
                self.assertEqual(self.project.work_items.explain(item["id"])["item"], done)
                manifest.assert_called_once_with(snapshot["id"])
        self.assertEqual(done["delivery"], binding["delivery"])
        self.assertIsNone(done["snapshot_id"])
        self.assertIsNone(done["verification"])
        report = storage.audit(self.project)
        self.assertEqual(report["work_item_events_skipped"], 0)
        self.assertEqual(report["references"]["work_item_snapshots"], 1)

    def test_strict_correction_needs_retained_acceptance_and_refuses_old_implicit_completion(self):
        store = self.project.snapshots
        captured = store.capture_files(self.project.workspace)
        snapshot = store.create(captured, goal="Goal", state="State", run="run-1", outcome="done",
            summary="Embedded proof", verification={"passed": True, "code_digest": captured["code_digest"]})
        store.publish(snapshot)
        binding = bind_delivery(self.project, self.item()["id"], snapshot["id"])
        dropped = self.change(binding, "dropped", reason="Mistaken disposition")
        with self.assertRaisesRegex(Denied, "verified_snapshot_v1:.*passing digest-bound verification"):
            self.change(dropped, "done", snapshot_id=snapshot["id"])
        # The action itself must reject an embedded result, not rely on replay.
        items = self.project.work_items
        with patch.object(items, "effective_verification_projection", return_value=(snapshot["verification"], None)), \
                patch.object(items, "_commit_transition", side_effect=AssertionError("reached commit")), \
                self.assertRaisesRegex(Denied, "retained"):
            self.change(dropped, "done", snapshot_id=snapshot["id"])
        # Retain a synthetic valid local acceptance receipt, independent of the embedded proof.
        self.config = dataclasses.replace(self.config,
            sandbox=dataclasses.replace(self.config.sandbox, check_reuse=True))
        self.project.config = self.config
        scope = acceptance.scope(self.project)
        self.assertIsNotNone(scope)
        receipt_id = acceptance._retain(self.project.root, {"schema": 1,
            "code_digest": snapshot["code_digest"], "scope": scope, "passed": True,
            "producer": {"kind": "verify", "id": "a" * 32, "run": "a" * 32},
            "commands": [{"id": "b" * 32, "exit_code": 0, "reason": "exited"}]})
        failed = {"source": "retained_acceptance", "receipt_id": receipt_id, "passed": False,
                  "code_digest": captured["code_digest"]}
        with patch.object(items, "effective_verification_projection", return_value=(failed, None)), \
                patch.object(items, "_commit_transition", side_effect=AssertionError("reached commit")), \
                self.assertRaisesRegex(Denied, "passing"):
            self.change(dropped, "done", snapshot_id=snapshot["id"])
        done = self.change(dropped, "done", snapshot_id=snapshot["id"])
        self.assertEqual(done["completion_policy"], VERIFIED_SNAPSHOT)
        self.assertIsNone(done["completion_evidence"])
        self.assertEqual(done["verification"]["receipt_id"], receipt_id)
        with patch.object(store, "binding", wraps=store.binding) as manifest, \
                patch.object(items, "acceptance_receipt", wraps=items.acceptance_receipt) as receipt:
            self.assertEqual(items.explain(done["id"])["item"], done)
            manifest.assert_called_once_with(snapshot["id"])
            receipt.assert_called_once_with(receipt_id)
        relabeled = {**done, "completion_policy": HOLDER_ATTESTATION}
        self.assert_replay_accepted(relabeled)
        self.assert_replay_denied({**relabeled, "verification_scope": None})
        self.assert_replay_accepted({**done, "verification": snapshot["verification"], "verification_scope": None})
        legacy = dict(done)
        del legacy["completion_policy"], legacy["completion_evidence"]
        corrupt_history_record(self.project, done["id"], done["rev"], record=legacy)
        self.configure(default=HOLDER_ATTESTATION)
        with self.assertRaisesRegex(Denied, "Done requires completion_policy and completion_evidence"):
            self.project.work_items.get(done["id"])
        # The warm item projection is invalidated with the history: a rebuilt
        # index still refuses the old form, and audit reports it as corrupt.
        forget_ledger(self.project.root)
        with self.assertRaisesRegex(Denied, "Done requires completion_policy and completion_evidence"):
            self.project.work_items.get(done["id"])
        report = self.project.work_items.audit()
        self.assertFalse(report["consistent"])
        self.assertEqual(report["corrupt_count"], 1)
        self.assertIn("Done requires completion_policy and completion_evidence", report["corrupt"][0]["error"])

    def test_retired_pre_binding_proof_preserves_failed_result_and_checks_immutable_source(self):
        queues = {**self.config.queues, HISTORY_QUEUE: _HISTORY_MAX_DECL}
        self.project = Project(dataclasses.replace(self.config, queues=queues), self.project.name)
        store = self.project.snapshots
        captured = store.capture_files(self.project.workspace)
        proof = {"passed": False, "code_digest": captured["code_digest"]}
        snapshot = store.create(captured, goal="Goal", state="State", run="run-1", outcome="done",
                                summary="Retired proof", verification=proof)
        store.publish(snapshot)
        doing = self.change(self.item(), "doing")
        done = lifecycle.successor(doing, "done", "worker", None, None)
        done.update(snapshot_id=snapshot["id"], verification=proof, delivered_tree=captured["code_digest"],
                    completion_rule=None, completion_policy="retired." + "x" * 56, completion_evidence={"note": "kept verbatim"})
        items = self.project.work_items
        items._append_history(done["id"], done["rev"], done)
        forget_ledger(self.project.root)
        self.assertEqual(items.get(done["id"]), done)
        self.assertEqual(items.explain(done["id"], limit=1)["item"], done)
        self.assertEqual(closed_pages.page_readonly(items, limit=10)["items"][0]["completion_policy"], done["completion_policy"])
        self.assertIsNone(closed_pages.page_readonly(items, limit=10)["items"][0]["completion_rule"])
        detail = notices.detail_payload(items, done)
        self.assertIs(detail["verification"]["passed"], False)
        self.assertEqual(storage.audit(self.project)["references"]["work_item_snapshots"], 1)
        for changes in ({"delivered_tree": "c" * 64}, {"verification_scope": "d" * 64},
                        {"verification": {**proof, "passed": True}}, {"verification": {**proof, "passed": 0}}):
            with self.subTest(changes=changes):
                self.assert_replay_denied({**done, **changes})

    def test_tool_attaches_evidence_and_rejects_caller_actor_or_policy(self):
        self.configure(by_role={"worker": HOLDER_ATTESTATION})
        doing = self.change(self.item(), "doing")
        ctx = self.context("worker")
        args = {"id": doing["id"], "expected_rev": doing["rev"], "status": "done",
                "evidence": {"statement": "Checked end to end", "checks": [{"passed": True}], "count": 1}}
        for field in ("actor", "completion_policy", "completion_rule"):
            with self.assertRaises(Denied):
                ctx.handle("work_items_transition", {**args, field: "reporter"})
        done = ctx.handle("work_items_transition", args)
        self.assertEqual(done["actor"], "worker")
        self.assertEqual(done["completion_policy"], HOLDER_ATTESTATION)
        self.assertEqual(done["completion_evidence"], args["evidence"])
        self.assertEqual(ctx.handle("work_items_read", {"id": doing["id"]})["history"][-1], done)

    def reload(self, text):
        self.file.write_text(text, encoding="utf-8")
        self.config = load(self.file)
        self.project = Project(self.config, self.project.name)

    def test_delivery_without_snapshot_checks_binding_not_verification(self):
        self.reload(self.file.read_text().replace("require_snapshot = true", "require_snapshot = false", 1))
        item = self.item()
        with self.assertRaisesRegex(Denied, "prior exact snapshot"):
            self.change(item, "done")
        snapshots = self.project.snapshots
        sid = snapshots.get()["id"]
        bound = bind_delivery(self.project, item["id"], sid)
        with self.assertRaisesRegex(Denied, "must be null"):
            self.change(bound, "done", snapshot_id=sid)
        with patch.object(snapshots, "binding", return_value={"id": sid, "code_digest": "a" * 64}), \
                self.assertRaisesRegex(Denied, "Delivery does not match"):
            self.change(bound, "done")
        done = self.change(bound, "done")
        self.assertEqual(done["delivery"], bound["delivery"])
        self.assertIsNone(done["verification"])

    def test_snapshot_without_delivery_requires_retained_published_and_passing(self):
        self.reload(self.file.read_text().replace("require_delivery = true", "require_delivery = false", 1))
        item = self.item()
        snapshots = self.project.snapshots
        with self.assertRaisesRegex(Denied, "requires a snapshot_id"):
            self.change(item, "done")
        with self.assertRaisesRegex(Denied, "passing digest-bound"):
            self.change(item, "done", snapshot_id=snapshots.get()["id"])
        captured = snapshots.capture_files(self.project.workspace)
        snapshot = snapshots.create(captured, goal="Goal", state="State", run="run-1", outcome="done",
            summary="Embedded proof", verification={"passed": True, "code_digest": captured["code_digest"]})
        with self.assertRaisesRegex(Denied, "retained published"):
            self.change(item, "done", snapshot_id=snapshot["id"])
        snapshots.publish(snapshot)
        with patch("mizu.work_items.lock", wraps=lock) as guard:
            done = self.change(item, "done", snapshot_id=snapshot["id"])
        self.assertEqual(guard.call_args_list[0].args[0].name, "publication.lock")
        self.assertIsNone(done["delivery"])
        self.assertEqual(done["verification"], snapshot["verification"])
        self.assertEqual(self.project.work_items.get(item["id"]), done)

    def test_noncoding_custom_policy_and_history_stable_after_config_change(self):
        original = self.file.read_text()
        text = original.replace(HOLDER_ATTESTATION, "review_notes_v1").replace(
            'required_keys = ["statement"]', 'required_keys = ["summary", "review"]')
        marker = "[completion_evidence.by_role]\n"
        self.reload(text.replace(marker, marker + 'worker = "review_notes_v1"\nreviewer = "review_notes_v1"\n'))
        role = self.config.roles["worker"]
        tools = tool_definitions(role.capabilities, role=role, config=self.config)
        manual = next(t["description"] for t in tools if t["operation"] == "work_items_transition")
        self.assertIn("review_notes_v1", manual)
        self.assertIn('"required_keys":["summary","review"]', manual)
        self.assertNotIn(VERIFIED_SNAPSHOT, manual)
        self.assertNotIn("reviewer", manual.split("Your done policy:")[-1])
        # Ordinary needs the holder and both nonblank keys, no snapshot.
        doing = self.change(self.item(), "doing")
        with self.assertRaisesRegex(Denied, "review_notes_v1: evidence.review is required"):
            self.change(doing, "done", evidence={"summary": "Checked"})
        with self.assertRaisesRegex(Denied, "review_notes_v1: evidence.summary is required"):
            self.change(doing, "done", evidence={"summary": "  ", "review": "ok"})
        with self.assertRaisesRegex(Denied, "review_notes_v1: snapshot-related fields must be null"):
            self.change(doing, "done", snapshot_id="a" * 64,
                        evidence={"summary": "Checked", "review": "ok"})
        with self.assertRaisesRegex(Denied, "review_notes_v1: ordinary completion requires the current holder"):
            self.change(doing, "done", actor="reviewer",
                        evidence={"summary": "Checked", "review": "ok"})
        done = self.context().handle("work_items_transition", {
            "id": doing["id"], "expected_rev": doing["rev"], "status": "done",
            "evidence": {"summary": "Checked", "review": "ok"}})
        self.assertEqual(done["completion_policy"], "review_notes_v1")
        for key in ("snapshot_id", "verification", "delivered_tree", "verification_scope"):
            self.assertIsNone(done[key])
        # Dropped correction needs a reason but no holder check.
        fresh = self.project.work_items.create(actor="reviewer", idempotency_key="completion-dropped",
            title="Complete with recorded evidence")["record"]["work_item"]
        dropped = self.change(fresh, "dropped", actor="reviewer", reason="Superseded")
        with self.assertRaisesRegex(Denied, "review_notes_v1: dropped correction requires a nonempty reason"):
            self.change(dropped, "done", evidence={"summary": "Fix", "review": "ok"})
        corrected = self.change(dropped, "done", reason="Correct instead",
                                evidence={"summary": "Fix", "review": "ok"})
        self.assertEqual(corrected["completion_policy"], "review_notes_v1")
        self.assertEqual(corrected["completion_rule"]["case"], "dropped")
        # Change the same label and compare identical attachments across a cold rebuild.
        self.reload(self.file.read_text().replace("require_reason = false", "require_reason = true"))
        another = self.project.work_items.create(actor="worker", idempotency_key="edited", title="Edited")
        active = self.change(another["record"]["work_item"], "doing")
        edited = self.change(active, "done", evidence=done["completion_evidence"], reason="Ready")
        self.assertEqual(edited["completion_policy"], done["completion_policy"])
        self.assertFalse(done["completion_rule"]["require_reason"])
        self.assertEqual(edited["completion_rule"], dict(done["completion_rule"], require_reason=True))
        # Later deployment edits do not rewrite history.
        self.reload(original)
        new = self.project.work_items.create(actor="worker", idempotency_key="after", title="New")["record"]["work_item"]
        with self.assertRaisesRegex(Denied, "inline evidence is not accepted"):
            self.change(new, "done", evidence=done["completion_evidence"])
        forget_ledger(self.project.root)
        self.assertEqual(self.project.work_items.get(done["id"]), done)
        self.assertEqual(self.project.work_items.get(corrected["id"]), corrected)
        self.assertEqual(self.project.work_items.get(edited["id"]), edited)
        self.project.work_items.audit()

    def writer_record(self, payload, **changes):
        request = payload["request"]
        record = lifecycle.manual_plan(request["previous"], status=request["status"],
                                       actor="worker", reason=request.get("reason"))
        return {"item": request["item"], "rev": request["expected_rev"] + 1,
                "status": request["status"], "record": {**record, **changes}}

    def test_configured_writer_produces_transition_records(self):
        self.configure_writer()
        item = self.item()
        context = self.context()
        seen = []

        def writer(_context, payload):
            seen.append(payload["request"])
            return self.writer_record(payload)

        with patch("mizu.driver_tools.op_driver_call", writer):
            doing = context.handle("work_items_transition", {
                "id": item["id"], "expected_rev": item["rev"], "status": "doing"})
        self.assertEqual(seen[0]["previous"], item)
        self.assertEqual((seen[0]["expected_rev"], seen[0]["status"]), (item["rev"], "doing"))
        self.assertNotIn("reason", seen[0])
        self.assertEqual((doing["status"], doing["rev"], doing["holder"]),
                         ("doing", item["rev"] + 1, "worker"))
        self.assertEqual(self.project.work_items.current(item["id"]), doing)
        with patch("mizu.driver_tools.op_driver_call", writer):
            opened = context.handle("work_items_transition", {
                "id": item["id"], "expected_rev": doing["rev"], "status": "open",
                "reason": "release"})
        self.assertEqual((seen[1]["reason"], opened["status"], opened["holder"]),
                         ("release", "open", None))
        self.assertEqual(self.project.work_items.current(item["id"]), opened)

    def test_configured_writer_forged_or_missing_record_is_refused(self):
        self.configure_writer()
        item = self.item()
        context = self.context()
        args = {"id": item["id"], "expected_rev": item["rev"], "status": "doing"}
        forged = lambda _context, payload: self.writer_record(
            payload, rev=payload["request"]["expected_rev"] + 2)
        other_item = lambda _context, payload: self.writer_record(payload, id="wi_" + "0" * 32)
        for bad in (forged, other_item, lambda *_: {}, lambda *_: {"record": "not a record"}):
            with self.subTest(bad=bad), patch("mizu.driver_tools.op_driver_call", bad), \
                    self.assertRaises(Denied):
                context.handle("work_items_transition", args)
            self.assertEqual(self.project.work_items.current(item["id"]), item)

    def test_configured_writer_refuses_stale_revision_before_the_driver(self):
        self.configure_writer()
        item = self.item()
        calls = []
        with patch("mizu.driver_tools.op_driver_call", lambda *args: calls.append(args) or {}), \
                self.assertRaisesRegex(Denied, "revision changed"):
            self.context().handle("work_items_transition", {
                "id": item["id"], "expected_rev": item["rev"] + 1, "status": "doing"})
        self.assertEqual(calls, [])
        self.assertEqual(self.project.work_items.current(item["id"]), item)

    def test_configured_writer_blocked_wait_registers_at_the_host_point(self):
        self.configure_writer()
        target = self.item()
        waiter = self.project.work_items.create(
            actor="worker", idempotency_key="writer-waiter",
            title="Wait on a target")["record"]["work_item"]
        wait = {"kind": "object_resolved", "subject": {"type": "work_item", "id": target["id"]}}
        seen = []

        def writer(_context, payload):
            seen.append(payload["request"])
            record = lifecycle.manual_plan(payload["request"]["previous"], status="blocked",
                                           actor="worker", reason=None)
            self.assertIsNone(record["wait"])
            return {"item": payload["request"]["item"],
                    "rev": payload["request"]["expected_rev"] + 1,
                    "status": "blocked", "record": record}

        with patch("mizu.driver_tools.op_driver_call", writer):
            blocked = self.context().handle("work_items_transition", {
                "id": waiter["id"], "expected_rev": waiter["rev"],
                "status": "blocked", "wait": wait})
        self.assertEqual(seen[0]["status"], "blocked")
        self.assertEqual(blocked["status"], "blocked")
        self.assertEqual(blocked["wait"]["kind"], "object_resolved")
        self.assertEqual(blocked["wait"]["subject"], wait["subject"])
        self.assertEqual(self.project.work_items.current(waiter["id"]), blocked)

    def test_configured_writer_leaves_retirement_native(self):
        from mizu.work_items import MAX_REVISIONS
        self.configure_writer()
        item = self.item()
        with patch("mizu.driver_tools.op_driver_call",
                   side_effect=AssertionError("retirement stays native")), \
                self.assertRaisesRegex(Denied, "Retirement requires"):
            self.context().handle("work_items_transition", {
                "id": item["id"], "expected_rev": MAX_REVISIONS,
                "status": "dropped", "reason": "Exhausted"})
