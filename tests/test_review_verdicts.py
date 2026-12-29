"""Fake-engine end-to-end typed review sealing and publication, offline only."""
import dataclasses
import json
import time
from unittest.mock import patch
import unittest

from support import TOOL_DEFINITIONS, ScriptDriver
from test_vcs_publish import (PublishFixture, PUSH_OK, adapter_settings, approve,
                              current_digest, make_context, with_caps)
from mizu import storage, storage_runs
from mizu_development import reviews
from mizu.config import load
from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, digest, read_json, write_json
from mizu.protocol import tool_definitions
from mizu_development.publication import Publication
from mizu.project import Project
from mizu.runtime import Engine
from mizu.unit_prompts import prompt_for, prompt_delta_for


class ReviewVerdictTests(PublishFixture):
    author_roles = ("worker",)

    def setUp(self):
        super().setUp()
        config, self.publisher = with_caps(self, "worker", ["vcs_publish"])
        self.config = dataclasses.replace(
            config, publication=dataclasses.replace(config.publication, reviewers=("reviewer",), required_approvals=1),
            vcs={**config.vcs, **adapter_settings(PUSH_OK)})
        roles = dict(self.config.roles)
        roles["reviewer"] = dataclasses.replace(roles["reviewer"], on_change=False)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self.human_go = approve(self, "main", current_digest(self))

    def review(self, verdict="approve", summary="No material findings.", role="reviewer", **extra):
        def work(ctx, *_):
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": summary,
                                  **({"review_verdict": verdict} if verdict is not None else {}), **extra})
        result = Engine(self.config, driver=ScriptDriver(work)).run(
            self.project, role, event_trigger=False)
        self.assertEqual(result.get("status"), "completed", result)
        return result

    def publish(self):
        return make_context(self, self.config, self.publisher, review=False).handle(
            "vcs_publish", {"op": "push", "branch": "main"})

    def denied(self):
        with self.assertRaisesRegex(Denied, "typed approval"):
            self.publish()

    def add_reviewers(self):
        roles = dict(self.config.roles)
        for name in ("auditor", "inspector"):
            roles[name] = dataclasses.replace(roles["reviewer"], name=name, on_change=True)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        settings = self.project.root / "project.toml"
        settings.write_text(settings.read_text().replace(json.dumps(self.project.roles),
            json.dumps([*self.project.roles, "auditor", "inspector"])))
        self.project.refresh_settings()

    def select_quorum(self, names, required):
        self.config = dataclasses.replace(self.config, publication=dataclasses.replace(
            self.config.publication, reviewers=names, required_approvals=required))
        self.project.config = self.config

    def approvals(self):
        return reviews.require_approvals(
            make_context(self, self.config, self.publisher, review=False), current_digest(self))

    def publication_state(self):
        return reviews.publication_state(self.context())

    def test_review_receipt_requires_the_reviewer_as_author(self):
        result = self.review()
        receipt = self.project.snapshots.get(result["snapshot"])
        self.assertEqual(receipt["author"], "reviewer")
        # Even a content-addressed receipt with matching cursor and run file
        # cannot count when its author contradicts the typed verdict.
        receipt.pop("id")
        receipt["author"] = "worker"
        other = digest(canonical(receipt))
        root = self.project.root
        write_json(root / "snapshots" / f"{other}.json", dict(receipt, id=other))
        cursor = root / "observed/reviewer.json"
        write_json(cursor, dict(read_json(cursor), review_receipt=other))
        write_json(root / "runs" / result["run"] / "review.json",
                   {"snapshot": other, "review": receipt["review"]})
        self.denied()

    def test_verdict_wakes_the_trusted_author_of_the_reviewed_snapshot(self):
        captured = self.project.snapshots.capture_files(self.project.workspace)
        authored = self.project.snapshots.create(
            captured, goal=self.project.goal, state="Authored.", run=None,
            outcome="wait", summary="Authored", author="worker")
        self.project.snapshots.publish(authored)
        with patch("mizu.delivery_settlement.finalized", side_effect=OSError("interrupted finalization")):
            with self.assertRaises(OSError):
                self.review()
        self.assertEqual(self.author_notices(), [])
        self.denied()
        result = self.review()
        receipt = self.project.snapshots.get(result["snapshot"])
        self.assertEqual(receipt["review"]["reviewed_snapshot"], authored["id"])
        self.assertEqual(self.author_notices(), [{
            "kind": "review", "reviewed_snapshot": authored["id"], "reviewer": "reviewer",
            "verdict": "approve", "receipt": receipt["id"],
        }])

    def test_publication_state_matched_receipt_is_conclusive_even_if_scan_stops(self):
        self.review("changes_requested")
        with patch.object(Publication, "list_receipts", side_effect=LimitExceeded("Bounded read")):
            self.assertEqual(self.publication_state()["cause"], "changes_requested")
        # A validated exact-digest match is conclusive even when the scan bound
        # stopped; only an absent or unreadable match falls back to review state.
        with patch.object(Publication, "list_receipts", return_value={
                "publications": [{"code_digest": self.project.snapshots.get()["code_digest"]}],
                "scan_stopped": True}):
            self.assertEqual(self.publication_state()["cause"], "published")
        with patch.object(Publication, "list_receipts", return_value={
                "publications": [], "scan_stopped": True}):
            self.assertEqual(self.publication_state()["cause"], "changes_requested")

    def test_publication_state_uses_current_exact_approval_quorum(self):
        self.add_reviewers()
        self.select_quorum(("auditor", "reviewer", "inspector"), 2)
        self.assertEqual(self.publication_state()["cause"], "awaiting_review")
        self.review()
        reviewer = self.project.root / "observed" / "reviewer.json"
        auditor = self.project.root / "observed" / "auditor.json"
        write_json(auditor, read_json(reviewer))
        self.assertEqual(self.publication_state()["cause"], "awaiting_review")
        auditor.write_text("not JSON")
        self.assertEqual(self.publication_state()["cause"], "awaiting_review")
        self.review("changes_requested", role="inspector")
        self.assertEqual(self.publication_state()["cause"], "changes_requested")
        self.review(role="auditor")
        self.assertEqual(self.publication_state()["cause"], "approved_queued")
        self.select_quorum((), 0)
        self.assertEqual(self.publication_state()["cause"], "review_not_configured")

    def test_one_of_two_counts_only_selected_holders_in_config_order(self):
        self.add_reviewers()
        self.select_quorum(("auditor", "reviewer"), 1)
        self.review(role="inspector")
        self.denied()  # An authorized but unselected approval contributes zero.
        self.review()
        approvals = self.approvals()
        self.assertIsInstance(approvals, tuple)
        self.assertEqual([saved["review"]["role"] for saved in approvals], ["reviewer"])
        self.assertEqual(self.publish()["review"], list(approvals))
        self.review(role="auditor")
        self.assertEqual([saved["review"]["role"] for saved in self.approvals()],
                         ["auditor", "reviewer"])  # Return all counted receipts, not just N.

    def test_two_of_three_missing_invalid_or_rejecting_holder_is_not_a_veto(self):
        self.add_reviewers()
        self.select_quorum(("inspector", "auditor", "reviewer"), 2)
        self.review()
        self.denied()  # N-1 cannot satisfy the threshold.
        self.review(role="auditor")
        third = self.project.root / "observed" / "inspector.json"
        self.assertFalse(third.exists())
        expected = self.approvals()
        self.assertEqual([saved["review"]["role"] for saved in expected], ["auditor", "reviewer"])
        self.assertEqual(self.publish()["review"], list(expected))  # Missing third.
        self.review("changes_requested", role="inspector")
        self.assertEqual(self.publish()["review"], list(expected))  # Rejection is zero, not veto.
        third.write_text("not json")
        self.assertEqual(self.publish()["review"], list(expected))
        write_json(third, read_json(self.project.root / "observed" / "reviewer.json"))
        self.assertEqual(self.approvals(), expected)  # A copied cursor cannot count twice.
        self.select_quorum(("inspector", "auditor", "reviewer"), 3)
        self.denied()

    def test_multiple_holders_seal_independently_and_cannot_substitute_for_selected_holder(self):
        self.add_reviewers()
        self.config = dataclasses.replace(self.config,
            publication=dataclasses.replace(self.config.publication, reviewers=("auditor",), required_approvals=1))
        self.project.config = self.config
        source = self.project.snapshots.get()

        def seal(ctx, *_):
            self.assertTrue(reviews.prompt(ctx)["review_authority"]["authorized"])
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Independent review",
                                  "review_verdict": "approve"})
        engine = Engine(self.config, driver=ScriptDriver(seal))
        for name in ("inspector", "auditor"):
            result = engine.run(self.project, name)
            self.assertEqual(result.get("status"), "completed", result)
            review = result["finish"]["review"]
            self.assertEqual(review, {"verdict": "approve", "role": name,
                "run": result["run"], "reviewed_snapshot": source["id"]})
            cursor = read_json(self.project.root / "observed" / f"{name}.json")
            self.assertEqual(reviews.cursor_review(
                self.project, name, cursor, source)[1], review)
            self.assertEqual(engine.run(self.project, name).get("skipped"), "unchanged")
            if name == "inspector":
                self.denied()  # No scan/fallback to the other authorized holder.
                with self.assertRaises(Denied):
                    reviews.cursor_review(self.project, "auditor", cursor, source)
                write_json(self.project.root / "observed" / "auditor.json", cursor)
                self.denied()  # Even a copied cursor cannot impersonate A.
        self.assertTrue(self.publish()["published"])
        successor = self.project.snapshots.create(
            {key: source[key] for key in ("files", "code_digest", "skipped", "bytes")},
            goal=source["goal"], state="Same code, new review input", run=None,
            outcome="wait", summary="Successor", parent=source["id"])
        self.project.snapshots.publish(successor)
        # Both holders are bound to the reviewed digest, so the same-code
        # successor needs no second verdict for either of them.
        for name in ("inspector", "auditor"):
            self.assertEqual(engine.run(self.project, name).get("skipped"), "unchanged")
        self.assertEqual([saved["review"]["role"] for saved in self.approvals()], ["auditor"])
        self.assertTrue(self.publish()["published"])

    def test_ungranted_reader_and_reviewer_name_cannot_seal(self):
        for name in ("searcher", "reviewer"):
            ctx = self.context(name)
            ctx.role = dataclasses.replace(ctx.role,
                capabilities=tuple(cap for cap in ctx.role.capabilities if cap != "review_verdict"))
            self.assertFalse(reviews.authorized(ctx.role))
            with self.assertRaises(Denied):
                ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Not authorized",
                                      "review_verdict": "approve"})
            self.assertFalse((ctx.run_dir / "finish-intent.json").exists())

    def test_selected_holder_revocation_denies_existing_approval(self):
        self.review()
        roles = dict(self.config.roles)
        roles["reviewer"] = dataclasses.replace(roles["reviewer"],
            capabilities=tuple(cap for cap in roles["reviewer"].capabilities if cap != "review_verdict"))
        self.config = dataclasses.replace(self.config, roles=roles)
        self.denied()

    def revoke_reviewer(self):
        roles = dict(self.config.roles)
        roles["reviewer"] = dataclasses.replace(roles["reviewer"],
            capabilities=tuple(cap for cap in roles["reviewer"].capabilities if cap != "review_verdict"))
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config

    def test_deauthorized_holder_history_stays_visible_but_counts_for_nothing(self):
        self.review()
        source = self.project.snapshots.get()
        cursor = read_json(self.project.root / "observed" / "reviewer.json")
        # The global grant does not keep a removed project role in quorum.
        with patch.object(self.project, "roles", ["worker"]):
            self.denied()
            self.assertEqual(self.publication_state()["cause"], "awaiting_review")
        self.revoke_reviewer()
        # Historical fact: the structurally valid receipt still reads under
        # its recorded holder identity despite the lost trust.
        self.assertEqual(reviews.cursor_review(
            self.project, "reviewer", cursor, source)[1], cursor["review"])
        # Readiness is current trust, not history: no authorized approval.
        self.assertEqual(self.publication_state()["cause"], "awaiting_review")
        self.assertEqual(self.context("reviewer").handle("diff", {})["base_snapshot"], source["id"])
        # New decision: the same receipt no longer counts; publish stays denied.
        with self.assertRaisesRegex(Denied, "typed approval"):
            self.approvals()
        self.denied()

    def test_renamed_holder_receipt_stays_readable_but_counts_for_nothing(self):
        self.review()
        source = self.project.snapshots.get()
        cursor = read_json(self.project.root / "observed" / "reviewer.json")
        roles = dict(self.config.roles)
        del roles["reviewer"]
        roles["successor"] = dataclasses.replace(self.config.roles["worker"], name="successor")
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        # The recorded identity still validates structurally under its own
        # name even though that holder no longer exists ...
        self.assertEqual(reviews.cursor_review(
            self.project, "reviewer", cursor, source)[1], cursor["review"])
        # Readiness counts currently authorized holders only.
        self.assertEqual(self.publication_state()["cause"], "awaiting_review")
        # ... but never under the new name, and never toward a new publish.
        with self.assertRaises(Denied):
            reviews.cursor_review(self.project, "successor", cursor, source)
        with self.assertRaisesRegex(Denied, "typed approval"):
            self.approvals()
        self.denied()

    def test_tampered_bindings_stay_denied_without_holder_trust(self):
        self.review()
        source = self.project.snapshots.get()
        cursor = read_json(self.project.root / "observed" / "reviewer.json")
        self.revoke_reviewer()
        for changed in (
                {**cursor, "code_digest": "c" * 64},
                {**cursor, "review": {**cursor["review"], "role": "worker"}},
                {**cursor, "review_receipt": "b" * 64}):
            with self.subTest(changed=changed):
                with self.assertRaises(Denied):
                    reviews.cursor_review(self.project, "reviewer", changed, source)
        self.denied()

    def test_unversioned_observed_cursor_is_not_a_review(self):
        self.review()
        source = self.project.snapshots.get()
        cursor = read_json(self.project.root / "observed" / "reviewer.json")
        cursor.pop("schema")
        with self.assertRaises(Denied):
            reviews.cursor_review(self.project, "reviewer", cursor, source)
        write_json(self.project.root / "observed" / "reviewer.json", cursor)
        self.assertEqual(self.publication_state()["cause"], "awaiting_review")

    def test_typed_approval_seals_immutable_run_and_snapshot_then_publishes(self):
        role = dataclasses.replace(self.config.roles["reviewer"], profile="primary")
        self.project.config = self.config = dataclasses.replace(
            self.config, roles={**self.config.roles, role.name: role})
        source = self.project.snapshots.get()
        result = self.review(wait_seconds=60, summary="Findings are tracked separately; this prose does not authorize.")
        receipt = self.project.snapshots.get(result["snapshot"])
        expected = {"verdict": "approve", "reviewed_snapshot": source["id"],
                    "role": "reviewer", "run": result["run"]}
        self.assertEqual(result["finish"]["review"], expected)
        self.assertEqual(receipt["review"], expected)
        self.assertEqual(receipt["parent"], source["id"])
        observed = read_json(self.project.root / "observed" / "reviewer.json")
        self.assertEqual(observed["snapshot"], source["id"])
        self.assertEqual(observed["review_receipt"], receipt["id"])
        self.assertEqual(observed["review"], expected)
        self.assertEqual(observed["wake_at"], receipt["wake_at"])
        self.assertEqual(self.project.snapshots.get()["id"], source["id"])
        from mizu.engine_config import effective, read_prompt_state, session_record
        path, _ = session_record(make_context(self, self.config, role), role.profile,
                                 effective(self.config, role, role.profile))
        session = read_prompt_state(path.parent)
        self.assertEqual(session["snapshot"], source["id"])
        self.assertIsNone(session["note_snapshot"])
        saved = self.project.root / "runs" / result["run"] / "review.json"
        self.assertEqual(read_json(saved), {"snapshot": receipt["id"], "review": expected})
        with self.assertRaisesRegex(Denied, "Immutable object conflict"):
            write_json(saved, {}, exclusive=True)
        # A legacy-shaped cursor naming the receipt in `snapshot` without
        # `review_receipt` is not a current review and no longer authorizes.
        legacy = dict(observed)
        legacy["snapshot"] = receipt["id"]
        del legacy["review_receipt"]
        write_json(self.project.root / "observed" / "reviewer.json", legacy)
        with self.assertRaises(Denied):
            reviews.cursor_review(self.project, "reviewer", legacy, source)
        self.denied()
        write_json(self.project.root / "observed" / "reviewer.json", observed)
        publication = self.publish()
        self.assertTrue(publication["published"])
        self.assertEqual(publication["review"], [read_json(saved)])

    def test_reviewed_digest_skips_same_code_successor_and_rearms_on_change(self):
        roles = dict(self.config.roles)
        roles["reviewer"] = dataclasses.replace(roles["reviewer"], on_change=True)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config

        self.review()
        source = self.project.snapshots.get()
        cursor_path = self.project.root / "observed" / "reviewer.json"
        cursor = read_json(cursor_path)
        self.assertEqual(cursor["snapshot"], source["id"])
        self.assertEqual(cursor["review_receipt"], self.project.snapshots.get(
            cursor["review_receipt"])["id"])
        # A review of the current digest does not retrigger itself.
        same = Engine(self.config, driver=ScriptDriver()).run(
            self.project, "reviewer")
        self.assertEqual(same.get("skipped"), "unchanged", same)

        successor = self.project.snapshots.create(
            {key: source[key] for key in ("files", "code_digest", "skipped", "bytes")},
            goal=source["goal"], state="New state, unchanged code", run=None,
            outcome="wait", summary="Same code, new snapshot", parent=source["id"])
        self.project.snapshots.publish(successor)
        self.assertEqual(Engine(self.config, driver=ScriptDriver()).run(
            self.project, "reviewer").get("skipped"), "unchanged")
        self.assertEqual(read_json(cursor_path), cursor)  # No verdict replaced.

        # New code re-arms the reviewer: the stale approval cannot dedup it.
        (self.project.workspace / "app.py").write_text("VALUE = 3\n")
        changed = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=source["goal"], state="Changed code", run=None,
            outcome="wait", summary="Changed code", parent=successor["id"])
        self.project.snapshots.publish(changed)
        result = Engine(self.config, driver=ScriptDriver()).run(
            self.project, "reviewer")
        self.assertEqual(result.get("status"), "completed", result)
        self.assertNotIn("review", result["finish"])

    def test_verdictless_exact_review_remains_retryable_on_existing_schedule(self):
        roles = dict(self.config.roles)
        roles["reviewer"] = dataclasses.replace(roles["reviewer"], on_change=True)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config

        self.review(None)
        source = self.project.snapshots.get()
        cursor = read_json(self.project.root / "observed" / "reviewer.json")
        self.assertEqual(cursor["snapshot"], source["id"])
        self.assertNotIn("review_receipt", cursor)
        self.denied()

        def no_verdict(ctx, *_):
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Still reviewing."})
        retry = Engine(self.config, driver=ScriptDriver(no_verdict)).run(
            self.project, "reviewer")
        self.assertEqual(retry.get("status"), "completed", retry)

        self.review("approve")
        completed = read_json(self.project.root / "observed" / "reviewer.json")
        self.assertEqual(completed["review"]["reviewed_snapshot"], source["id"])
        self.assertIn("review_receipt", completed)
        same = Engine(self.config, driver=ScriptDriver()).run(
            self.project, "reviewer")
        self.assertEqual(same.get("skipped"), "unchanged", same)

    def test_review_diff_spans_multiple_publications_from_last_reviewed_source(self):
        self.review()
        source = self.project.snapshots.get()
        cursor_path = self.project.root / "observed" / "reviewer.json"
        cursor = read_json(cursor_path)
        self.assertEqual(cursor["snapshot"], source["id"])
        for value in (5, 7):
            (self.project.workspace / "app.py").write_text(f"VALUE = {value}\n")
            previous = self.project.snapshots.get()
            captured = self.project.snapshots.capture_files(self.project.workspace)
            successor = self.project.snapshots.create(
                captured, goal=previous["goal"], state=f"Writer state {value}", run=None,
                outcome="wait", summary=f"Writer snapshot {value}", parent=previous["id"])
            self.project.snapshots.publish(successor)

        current = self.context("reviewer").handle("diff", {})
        self.assertEqual(current["base_snapshot"], source["id"])
        self.assertIn("-VALUE = 2", current["diff"])
        self.assertIn("+VALUE = 7", current["diff"])

        # Neither an incomplete pair nor a missing host-sealed run can
        # supply a typed cursor's base. Use the preceding distinct code.
        write_json(cursor_path, {k: v for k, v in cursor.items() if k != "review_receipt"})
        self.assertEqual(self.context("reviewer").handle("diff", {})["base_snapshot"], previous["id"])
        write_json(cursor_path, cursor)
        (self.project.root / "runs" / cursor["review"]["run"] / "review.json").unlink()
        stale = self.context("reviewer").handle("diff", {})
        self.assertEqual(stale["base_snapshot"], previous["id"])

    def test_legacy_and_changes_requested_never_approve_but_no_verdict_keeps_approval(self):
        self.denied()
        self.review(None, summary="APPROVED. approve. No findings. Ready for publication.")
        self.denied()
        self.review("changes_requested", summary="Approved (legacy prose)")
        self.denied()
        self.review()
        self.review("changes_requested")
        self.denied()
        requested = read_json(self.project.root / "observed" / "reviewer.json")
        self.review(None)
        self.assertEqual(read_json(self.project.root / "observed" / "reviewer.json")["review"],
                         requested["review"])
        self.denied()
        self.review()
        self.review(None, summary="approve")
        self.assertEqual(len(self.approvals()), 1)
        self.assertTrue(self.publish()["published"])

    def test_review_binding_requires_same_digest_and_live_tree(self):
        self.review()
        old = self.project.snapshots.get()
        capture = self.project.snapshots.capture_files(self.project.workspace)
        successor = self.project.snapshots.create(capture, goal=old["goal"], state="New state",
            run=None, outcome="wait", summary="Same code, new snapshot", parent=old["id"])
        self.project.snapshots.publish(successor)
        # Same code and the same live tree: the earlier verdict still counts.
        self.assertEqual(len(self.approvals()), 1)
        self.assertTrue(self.publish()["published"])

        # A changed live tree has a changed digest, which needs a new verdict.
        (self.project.workspace / "app.py").write_text("VALUE = 3\n")
        previous = self.project.snapshots.get()
        changed = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=previous["goal"], state="Changed code", run=None,
            outcome="wait", summary="Changed code", parent=previous["id"])
        self.project.snapshots.publish(changed)
        approve(self, "main", current_digest(self))
        with self.assertRaisesRegex(Denied, "typed approval"):
            self.approvals()
        self.denied()
        self.review()
        self.assertTrue(self.publish()["published"])

    def test_finish_tool_scopes_typed_verdict_to_authorized_reviewer(self):
        for name in ("worker", "searcher", "consult"):
            [finish] = [t for t in tool_definitions(("finish",), role=self.config.roles[name], config=self.config)
                       if t["operation"] == "finish"]
            self.assertNotIn("review_verdict", finish["inputSchema"]["properties"])
            self.assertNotIn("review_verdict", finish["description"])
            self.assertNotIn("A summary cannot approve", finish["description"])
        reviewer = self.config.roles["reviewer"]
        self.assertTrue(reviews.authorized(reviewer))
        [finish] = [t for t in tool_definitions(("finish",), role=reviewer, config=self.config)
                     if t["operation"] == "finish"]
        self.assertEqual(finish["inputSchema"]["properties"]["review_verdict"],
                         {"type": "string", "enum": ["approve", "changes_requested"]})
        self.assertIn("seal approve or changes_requested", finish["description"])
        self.assertIn("A summary cannot approve", finish["description"])
        # Revoking the capability removes both even for that role name.
        revoked = dataclasses.replace(reviewer, capabilities=tuple(
            cap for cap in reviewer.capabilities if cap != "review_verdict"))
        [finish] = [t for t in tool_definitions(("finish",), role=revoked, config=self.config)
                    if t["operation"] == "finish"]
        self.assertNotIn("review_verdict", finish["inputSchema"]["properties"])
        self.assertNotIn("A summary cannot approve", finish["description"])
        # Without a bound role/config the full manual and unscoped schema remain.
        self.assertEqual(tool_definitions(("finish",))[0]["inputSchema"], TOOL_DEFINITIONS["finish"][1])
        open_config = dataclasses.replace(self.config, publication=dataclasses.replace(
            self.config.publication, reviewers=(), required_approvals=0))
        [finish] = [t for t in tool_definitions(("finish",), role=reviewer, config=open_config)
                    if t["operation"] == "finish"]
        self.assertIn("review_verdict", finish["inputSchema"]["properties"])

    def test_state_only_republication_keeps_approval_and_skips_reviewer(self):
        roles = dict(self.config.roles)
        roles["reviewer"] = dataclasses.replace(roles["reviewer"], on_change=True)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self.review()
        reviewed = self.project.snapshots.get()
        cursor_path = self.project.root / "observed" / "reviewer.json"
        cursor = read_json(cursor_path)
        successor = self.project.snapshots.create(
            {key: reviewed[key] for key in ("files", "code_digest", "skipped", "bytes")},
            goal=reviewed["goal"], state="New state, same code", run=None,
            outcome="wait", summary="State-only successor", parent=reviewed["id"])
        self.project.snapshots.publish(successor)
        self.assertNotEqual(successor["id"], reviewed["id"])
        self.assertEqual(successor["code_digest"], reviewed["code_digest"])

        self.assertEqual(self.publication_state()["cause"], "approved_queued")
        self.assertEqual(len(self.approvals()), 1)
        self.assertEqual(Engine(self.config, driver=ScriptDriver()).run(
            self.project, "reviewer").get("skipped"), "unchanged")
        self.assertEqual(read_json(cursor_path), cursor)
        publication = self.publish()
        self.assertTrue(publication["published"])
        self.assertEqual(publication["review"][0]["review"]["reviewed_snapshot"], reviewed["id"])

    def test_same_digest_no_verdict_finish_preserves_approval_after_reopen(self):
        roles = dict(self.config.roles)
        roles["reviewer"] = dataclasses.replace(roles["reviewer"], on_change=True)
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        self.review()
        reviewed = self.project.snapshots.get()
        cursor_path = self.project.root / "observed" / "reviewer.json"
        approved = read_json(cursor_path)

        roles["reviewer"] = dataclasses.replace(roles["reviewer"], event_wakes=("operator", "queue"))
        self.config = dataclasses.replace(self.config, roles=roles)
        self.project.config = self.config
        successor = self.project.snapshots.create(
            {key: reviewed[key] for key in ("files", "code_digest", "skipped", "bytes")},
            goal=reviewed["goal"], state="Operator state, same code", run=None,
            outcome="wait", summary="Same-code operator successor", parent=reviewed["id"])
        self.project.snapshots.publish(successor)
        self.project.set_control(wake_generation="operator-resume")

        def no_verdict(ctx, *_):
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work",
                                  "summary": "Handled the operator wake."})
        resumed = Engine(self.config, driver=ScriptDriver(no_verdict)).run(
            self.project, "reviewer", event_trigger=True)
        self.assertEqual(resumed.get("status"), "completed", resumed)
        started = read_json(self.project.root / "runs" / resumed["run"] / "started.json")
        self.assertEqual(started["admission"], "operator")

        cursor = read_json(cursor_path)
        self.assertEqual(cursor["snapshot"], approved["snapshot"])
        self.assertEqual(cursor["review_receipt"], approved["review_receipt"])
        self.assertEqual(cursor["review"], approved["review"])
        self.assertEqual(len(self.approvals()), 1)

        from mizu.kernel import parse_queues
        queues = dict(self.config.queues or {})
        queues["review-wake"] = parse_queues({"review-wake": {
            "write": ["host"], "read": ["role:reviewer"], "wake": ["role:reviewer"]
        }})["review-wake"]
        self.config = dataclasses.replace(self.config, queues=queues)
        self.project = Project(self.config, self.project.name)
        self.project.kernel_queues.append("review-wake", {"text": "Wake reviewer"}, "host")
        queued = Engine(self.config, driver=ScriptDriver(no_verdict)).run(
            self.project, "reviewer", event_trigger=True)
        self.assertEqual(queued.get("status"), "completed", queued)
        started = read_json(self.project.root / "runs" / queued["run"] / "started.json")
        self.assertEqual(started["admission"], "queue")
        cursor = read_json(cursor_path)
        self.assertEqual(cursor["snapshot"], approved["snapshot"])
        self.assertEqual(cursor["review_receipt"], approved["review_receipt"])

        self.project = Project(self.config, self.project.name)
        same = Engine(self.config, driver=ScriptDriver()).run(
            self.project, "reviewer", event_trigger=True)
        self.assertEqual(same.get("skipped"), "no-event", same)

    def test_changed_digest_requires_new_verdict_and_rejects_old_approval(self):
        self.review()
        source = self.project.snapshots.get()
        cursor_path = self.project.root / "observed" / "reviewer.json"
        cursor = read_json(cursor_path)
        (self.project.workspace / "app.py").write_text("VALUE = 3\n")
        changed = self.project.snapshots.create(
            self.project.snapshots.capture_files(self.project.workspace),
            goal=source["goal"], state="Changed code", run=None,
            outcome="wait", summary="Changed code", parent=source["id"])
        self.project.snapshots.publish(changed)
        approve(self, "main", current_digest(self))
        self.denied()  # The earlier approval names the old digest.
        context = make_context(self, self.config, self.publisher, review=False)
        with self.assertRaisesRegex(Denied, "typed approval"):
            reviews.require_approvals(context, "0" * 64)

        # Relabeling the cursor digest cannot promote an old-digest receipt.
        forged = dict(cursor, code_digest=changed["code_digest"])
        write_json(cursor_path, forged)
        with self.assertRaisesRegex(Denied, "code digest"):
            reviews.cursor_review(self.project, "reviewer", forged, changed)
        self.denied()
        write_json(cursor_path, cursor)

        self.review()
        self.assertEqual(self.approvals()[0]["review"]["reviewed_snapshot"], changed["id"])
        self.assertTrue(self.publish()["published"])

    def test_review_identity_and_reviewed_snapshot_are_host_bound(self):
        self.review()
        source = self.project.snapshots.get()
        cursor = read_json(self.project.root / "observed" / "reviewer.json")
        self.assertEqual(reviews.cursor_review(
            self.project, "reviewer", cursor, source)[1], cursor["review"])
        with self.assertRaisesRegex(Denied, "code digest"):
            reviews.cursor_review(self.project, "reviewer", cursor,
                                  {**source, "code_digest": "0" * 64})
        for expected_role in ("worker", "", "missing"):
            with self.assertRaises(Denied):
                reviews.cursor_review(self.project, expected_role, cursor, source)
        for changed in (
                {**cursor, "snapshot": "a" * 64},
                {**cursor, "review_receipt": "b" * 64},
                {**cursor, "code_digest": "c" * 64},
                {**cursor, "review": {**cursor["review"], "role": "worker"}},
                {**cursor, "review": {**cursor["review"], "run": "0" * 32}},
                {**cursor, "review": {**cursor["review"], "reviewed_snapshot": "d" * 64}},
                {**cursor, "review": {**cursor["review"], "verdict": "changes_requested"}}):
            with self.subTest(changed=changed):
                with self.assertRaises(Denied):
                    reviews.cursor_review(self.project, "reviewer", changed, source)

    def test_identity_snapshot_and_authorization_are_not_caller_parameters(self):
        for name in ("worker", "searcher"):
            ctx = self.context(name)
            with self.assertRaisesRegex(Denied, "review_verdict"):
                ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "state": "Saved", "summary": "approve",
                                      "review_verdict": "approve"})
            self.assertFalse((ctx.run_dir / "finish-intent.json").exists())
        ctx = self.context("reviewer")
        for extra in ({"reviewed_snapshot": self.project.snapshots.get()["id"]},
                      {"reviewer_role": "reviewer"}, {"review": {"verdict": "approve"}}):
            for call in (ctx.handle, ctx.dispatch):
                with self.assertRaises(Denied):
                    call("finish", {"outcome": "wait", "summary": "review", **extra})
                self.assertFalse((ctx.run_dir / "finish-intent.json").exists())
        for verdict in ("approved", "APPROVE", "approve\n", None, True, {}, []):
            with self.assertRaises(Denied):
                ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "review", "review_verdict": verdict})
        self.denied()

    def test_default_closed_without_review_grants(self):
        self.assertEqual(load(self.file).publication.reviewers, ())
        closed = dataclasses.replace(self.config, roles=load(self.file).roles,
            publication=dataclasses.replace(self.config.publication, reviewers=(), required_approvals=0))
        ctx = self.context("reviewer")
        ctx.config = closed
        ctx.role = closed.roles["reviewer"]
        with self.assertRaises(Denied):
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "review", "review_verdict": "approve"})
        self.review()
        with self.assertRaises(Denied):
            reviews.require_approvals(make_context(self, closed, self.publisher, review=False), current_digest(self))
        self.config = closed
        self.denied()  # Valid human GO alone never satisfies an empty review requirement.

    def test_reviewer_identity_is_operator_policy_not_a_role_name_convention(self):
        # Transfer the grant as well as the publication selection. Merely
        # deselecting a holder no longer revokes its review capability.
        roles = dict(load(self.file).roles)
        roles["searcher"] = dataclasses.replace(roles["searcher"],
            capabilities=(*roles["searcher"].capabilities, "review_verdict"))
        self.config = dataclasses.replace(self.config, roles=roles, publication=dataclasses.replace(
            self.config.publication, reviewers=("searcher",), required_approvals=1))
        ctx = self.context("reviewer")
        with self.assertRaises(Denied):
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "review",
                                  "review_verdict": "approve"})
        ctx = self.context("searcher")
        ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "Material corrections",
                              "review_verdict": "changes_requested"})
        self.assertEqual(ctx.finished["review"], {"role": "searcher", "run": ctx.run_dir.name,
            "reviewed_snapshot": ctx.snapshot["id"], "verdict": "changes_requested"})

    def test_full_and_delta_prompts_state_host_authority(self):
        source = self.project.snapshots.get()["id"]
        for name in ("reviewer", "worker"):
            ctx = self.context(name)
            for builder, args in ((prompt_for, ()), (prompt_delta_for, ())):
                authority = json.loads(builder(ctx, *args))["review_authority"]
                self.assertEqual(authority, {"authorized": name == "reviewer",
                    "reviewed_snapshot": source if name == "reviewer" else None})
        ctx = self.context("reviewer")
        ctx.ephemeral = True
        self.assertFalse(reviews.prompt(ctx)["review_authority"]["authorized"])
        with self.assertRaises(Denied):
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "advice",
                                  "review_verdict": "approve"})
        self.denied()

    def test_publication_state_is_visible_to_roles_without_publish_grant(self):
        self.select_quorum((), 0)
        ctx = self.context("reviewer")
        self.assertNotIn("vcs_publish", ctx.role.capabilities)
        for builder, args in ((prompt_for, ()), (prompt_delta_for, ())):
            with self.subTest(builder=builder.__name__):
                state = json.loads(builder(ctx, *args))["publication_state"]
                self.assertEqual(state, {"cause": "review_not_configured", "verdict": None,
                                         "reviewer": None})
    def test_check_wait_leaves_the_verdict_for_the_resumed_reviewer(self):
        self.config, _ = with_caps(self, "reviewer", ["check_job", "experiment"])
        self.project.config = self.config
        ctx = self.context("reviewer")
        job = ctx.handle("check_job", {"action": "start", "script": "true"})
        wait = {"outcome": "wait", "summary": "Checking", "wait_for_check": job["id"]}
        with self.assertRaisesRegex(Denied, "wait_for_check"):
            ctx.handle("finish", {**wait, "review_verdict": "approve"})
        self.assertFalse((ctx.run_dir / "finish-intent.json").exists())
        self.assertTrue(ctx.handle("finish", wait)["sealed"])

    def test_bounded_runs_cannot_install_approval(self):
        def work(ctx, *_):
            ctx.bound_hit = "requests"
            ctx.handle("finish", {"outcome": "wait", "next_step": "Continue the work", "summary": "incomplete",
                                  "review_verdict": "approve"})
        result = Engine(self.config, driver=ScriptDriver(work)).run(self.project, "reviewer")
        self.assertEqual(result["finish"]["outcome"], "bounded")
        self.assertNotIn("review", result["finish"])
        self.assertFalse((self.project.root / "runs" / result["run"] / "review.json").exists())
        self.denied()

    def test_cursor_keeps_review_evidence_until_digest_changes(self):
        result = self.review()
        roots = storage._audit_collect(self.project)["live_ids"]
        self.assertIn(result["snapshot"], roots)
        path = self.project.root / "observed" / "reviewer.json"
        cursor = read_json(path)
        for missing in ("review", "review_receipt"):
            write_json(path, {k: v for k, v in cursor.items() if k != missing})
            self.assertIn("observed/reviewer.json", storage.audit(self.project)["reference_records_skipped_sample"])
            self.assertFalse(storage_runs.plan(self.project)["complete"])
        write_json(path, cursor)
        with patch.object(storage_runs.time, "time", return_value=time.time() + 400 * 86400):
            plan = storage_runs.plan(self.project)
            self.assertTrue(plan["complete"], plan)
            self.assertNotIn(result["run"], plan["runs"])
            self.review(None)
            plan = storage_runs.plan(self.project)
            self.assertTrue(plan["complete"], plan)
            self.assertNotIn(result["run"], plan["runs"])

            source = self.project.snapshots.get()
            (self.project.workspace / "app.py").write_text("VALUE = 3\n")
            changed = self.project.snapshots.create(
                self.project.snapshots.capture_files(self.project.workspace),
                goal=source["goal"], state="Changed code", run=None,
                outcome="wait", summary="Changed code", parent=source["id"])
            self.project.snapshots.publish(changed)
            self.review(None)
            plan = storage_runs.plan(self.project)
            self.assertTrue(plan["complete"], plan)
            self.assertIn(result["run"], plan["runs"])
        self.assertNotIn(result["snapshot"], storage._audit_collect(self.project)["live_ids"])

    def test_unsafe_or_corrupt_observation_never_approves(self):
        self.review()
        path = self.project.root / "observed" / "reviewer.json"
        original = read_json(path)
        for value in ([], {}, {**original, "snapshot": "b" * 64},
                      {**original, "review": {**original["review"], "role": "worker"}}):
            write_json(path, value)
            self.denied()
        from mizu.wake_evidence import OBSERVED_CURSOR_MAX_BYTES
        path.write_bytes(b"x" * (OBSERVED_CURSOR_MAX_BYTES + 1))
        self.denied()
        path.unlink()
        self.denied()

if __name__ == "__main__":
    unittest.main()
