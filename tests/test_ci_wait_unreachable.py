"""Adapter-owned CI reachability is holder-actionable liveness, never auto-resolution."""
import threading
from unittest import TestCase
from unittest.mock import patch

from mizu_development import vcs_reads
from mizu_development import vcs
from mizu_development import ci_waits
from mizu_development.ci_observation import POLL_STATE_FILE
from mizu_development.ci_requests import CiRequests, request_id
from mizu.errors import Busy, Denied
from mizu.fs import lock, write_json
from mizu.project import Project
from mizu.protocol import definitions
from mizu_development import project_config
from mizu_development.waits import ci_wait_identity
from mizu_development import open_pages
from support import ci_binding
from test_ci_waits import CiWaitFixture, SHA

OTHER = "c" * 40
REASON = "Pinned commit is outside the configured CI target"


class ReachabilityValidatorTests(TestCase):
    def answer(self, **changes):
        data = {"sha": SHA, "answer": "yes", "reason": ""}
        data.update(changes)
        return data

    def test_acceptable_answers_normalize_the_reason(self):
        self.assertEqual(vcs_reads.parse_ci_reachability(self.answer(), sha=SHA),
                         {"answer": "yes", "reason": ""})
        self.assertEqual(vcs_reads.parse_ci_reachability({"sha": SHA, "answer": "unknown"}, sha=SHA),
                         {"answer": "unknown", "reason": ""})
        self.assertEqual(vcs_reads.parse_ci_reachability(
            self.answer(answer="no", reason=REASON), sha=SHA),
            {"answer": "no", "reason": REASON})

    def test_bad_sha_echo_and_unknown_answer_are_denied(self):
        with self.assertRaisesRegex(Denied, "echo"):
            vcs_reads.parse_ci_reachability(self.answer(sha=OTHER), sha=SHA)
        with self.assertRaisesRegex(Denied, "answer"):
            vcs_reads.parse_ci_reachability(self.answer(answer="maybe"), sha=SHA)
        with self.assertRaisesRegex(Denied, "revision"):
            vcs_reads.parse_ci_reachability(self.answer(), sha="not-a-revision")

    def test_no_without_a_reason_is_denied(self):
        for reason in (None, ""):
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(Denied, "reason"):
                    answer = self.answer(answer="no")
                    if reason is not None:
                        answer["reason"] = reason
                    vcs_reads.parse_ci_reachability(answer, sha=SHA)

    def test_oversized_and_terminal_control_reasons_are_denied(self):
        for reason in ("r" * (vcs_reads.CI_REACHABILITY_REASON_MAX + 1),
                       "line\nbreak", "nul\x00", "\x1b[31mred"):
            with self.subTest(reason=repr(reason)):
                with self.assertRaisesRegex(Denied, "reason"):
                    vcs_reads.parse_ci_reachability(
                        self.answer(answer="no", reason=reason), sha=SHA)

    def test_query_is_internal_one_adapter_call_and_not_a_role_op(self):
        settings = {"command": ["adapter"], "timeout_seconds": 5, "max_bytes": 1024}
        response = {"sha": SHA, "answer": "no", "reason": REASON}
        with patch("mizu_development.vcs.invoke", return_value=response) as invoke:
            result = vcs_reads.ci_reachable(settings, SHA)
        self.assertEqual(result, {"answer": "no", "reason": REASON})
        invoke.assert_called_once_with(settings, {"op": "ci_reachable", "sha": SHA})
        self.assertEqual(vcs_reads.CI_REACHABILITY_OP, "ci_reachable")
        self.assertNotIn(vcs_reads.CI_REACHABILITY_OP, vcs_reads.READ_OPS)
        self.assertNotIn(vcs_reads.CI_REACHABILITY_OP,
                         definitions(project_config)["vcs_read"][1]["properties"]["op"]["enum"])


class UnreachableCiWaitTests(CiWaitFixture):
    def setUp(self):
        super().setUp()
        self.item = self.block()

    def answered(self, answer, reason=""):
        return patch("mizu_development.vcs_reads.ci_reachable",
                     return_value={"answer": answer, "reason": reason})

    def live(self, item_id=None):
        rows = open_pages.blocked_liveness(self.store)["items"]
        if item_id is None:
            return rows[0]
        row = next((r for r in rows if r["id"] == item_id), None)
        self.assertIsNotNone(row, f"blocked liveness has no row for {item_id}")
        return row

    def assert_pending(self):
        self.assertEqual(self.live()["state"], "pending")
        self.assertEqual(open_pages.page_ready(self.store, role_name="worker")["total"], 0)

    def plant_local_facts(self):
        vcs.inject_refs(self.project.root, {"published": OTHER, "other-published": SHA})
        identity = request_id(self.receipt["publication_id"], SHA, ["ci"])
        CiRequests(self.project.root).mark_dispatch(identity, {
            **ci_binding(identity, self.receipt["publication_id"]),
            "sha": SHA, "workflows": ["ci"], "dispatched_at": "2026-10-20T00:00:00+00:00", "attempt": 1, "covered": []})
        write_json(self.project.root / POLL_STATE_FILE,
                   {"failures": {"published": [{"sha": SHA, "check": "unit"}]}, "successes": {}})

    def test_no_with_reason_is_actionable_in_status_and_ready_without_a_transition(self):
        with self.answered("no", REASON) as query:
            row = self.live()
            self.assertEqual((row["state"], row["reason"], row["wait_kind"]),
                             ("impossible", REASON, "ci"))
            page = open_pages.page_ready(self.store, role_name="worker")
            live = page["items"][0]["wait_liveness"]
            self.assertEqual((live["state"], live["reason"]), ("impossible", REASON))
            current = self.store.get(self.item["id"])
            self.assertEqual((current["status"], current["rev"]), ("blocked", 2))
        query.assert_called_with(self.project.config.vcs, SHA)

    def test_yes_and_unknown_stay_pending_even_with_a_reason(self):
        for answer in ("yes", "unknown"):
            with self.subTest(answer=answer):
                with self.answered(answer, "adapter could not commit to absence"):
                    self.assert_pending()

    def test_no_stays_actionable_despite_any_local_head_request_or_poll_facts(self):
        self.plant_local_facts()
        with self.answered("no", REASON):
            self.assertEqual(self.live()["state"], "impossible")
            self.assertEqual(self.live()["reason"], REASON)
        for inventory in (patch("mizu_development.vcs.list_refs", side_effect=OSError("unreadable")),
                          patch("mizu_development.vcs.list_refs", return_value=["../escape"])):
            with inventory:
                with self.answered("no", REASON):
                    self.assertEqual(self.live()["state"], "impossible")
                with self.answered("yes"):
                    self.assert_pending()

    def test_local_head_request_and_poll_facts_do_not_override_adapter_yes(self):
        self.plant_local_facts()
        with self.answered("yes"):
            self.assert_pending()

    def test_empty_ref_inventory_and_missing_poll_file_do_not_decide(self):
        vcs.inject_refs(self.project.root, {})
        (self.project.root / POLL_STATE_FILE).unlink(missing_ok=True)
        with self.answered("no", REASON):
            self.assertEqual(self.live()["state"], "impossible")
        with self.answered("yes"):
            self.assert_pending()

    def test_adapter_error_or_malformed_answer_stays_pending(self):
        for failure in (Denied("adapter refused"), OSError("offline"),
                        ValueError("bad frame"), KeyError("reason")):
            with self.subTest(failure=failure):
                with patch("mizu_development.vcs_reads.ci_reachable", side_effect=failure):
                    self.assert_pending()
        with patch("mizu_development.vcs_reads.ci_reachable", return_value={"answer": "no"}):
            self.assert_pending()

    def test_current_evidence_or_unresolved_receipt_skips_the_query(self):
        with patch("mizu_development.ci_waits._read", return_value={}), self.answered("no", REASON) as query:
            self.assertIsNone(ci_waits.unreachable(self.store, self.item))
        self.assertEqual(query.call_count, 0)
        with patch("mizu_development.ci_waits._resolved", return_value=None), self.answered("no", REASON) as query:
            self.assertIsNone(ci_waits.unreachable(self.store, self.item))
        self.assertEqual(query.call_count, 0)

    def test_disabled_live_adapter_does_not_use_old_store_command(self):
        import dataclasses
        disabled = dataclasses.replace(self.config, vcs={**self.config.vcs, "command": []})
        with patch.object(self.project, "config", disabled), patch.object(vcs, "run") as run:
            self.assertIsNone(ci_waits.unreachable(self.store, self.item))
            run.assert_not_called()

    def test_held_doing_ci_wait_is_hinted_ready_and_not_counted_as_pending(self):
        seed = self.store.create(actor="worker", idempotency_key="held-ci-hint",
                                 title="Held CI hint")["record"]["work_item"]
        holding = self.store.transition(seed["id"], expected_rev=1,
                                        status="doing", actor="worker")
        held = self.store.transition(holding["id"], expected_rev=2, status="doing",
                                     actor="worker", wait=self.wait)
        self.assertEqual((held["status"], held["holder"], held["wait"]["kind"]),
                         ("doing", "worker", "ci"))

        probes, adapter = self.probing_adapter()
        with patch("mizu_development.vcs_reads.ci_reachable", side_effect=adapter):
            hints = self.store._ci_unreachable_hints(role_name="worker")
            self.assertEqual(hints.get(ci_wait_identity(held)), REASON)
            page = open_pages.page_ready(self.store, role_name="worker")

        by_id = {row["id"]: row for row in page["items"]}
        row = by_id[held["id"]]
        self.assertEqual((row["status"], row["wait_liveness"]["state"],
                          row["wait_liveness"]["reason"]), ("doing", "impossible", REASON))
        self.assertEqual(page["held_pending_waits"], 0)
        self.assertTrue(probes)
        self.assertEqual(probes, [{"acquired": True}] * len(probes))

    def test_clean_index_keeps_the_reopen_with_reason_guard(self):
        with self.answered("no", REASON) as query:
            with self.assertRaisesRegex(Denied, "Reopening blocked work requires a reason"):
                self.store.transition(self.item["id"], expected_rev=2, status="open", actor="worker")
            opened = self.store.transition(self.item["id"], expected_rev=2, status="open", actor="worker",
                                           reason="Pinned commit is no longer a branch head")
        self.assertEqual(opened["status"], "open")
        self.assertEqual(query.call_count, 2)

    def test_yes_and_unknown_answers_stay_pending_on_a_normal_reopen(self):
        for answer in ("yes", "unknown"):
            with self.subTest(answer=answer):
                item = self.block(key=f"pending-{answer}")
                with self.answered(answer, "adapter cannot commit to absence") as query:
                    opened = self.store.transition(item["id"], expected_rev=2, status="open", actor="worker")
                self.assertEqual(opened["status"], "open")
                self.assertEqual(query.call_count, 1)
                blocked_ids = [row["id"] for row in open_pages.blocked_liveness(self.store)["items"]]
                self.assertNotIn(item["id"], blocked_ids)

    def test_holder_reopens_with_a_reason_and_cannot_renew_without_it(self):
        with self.answered("no", REASON):
            with self.assertRaisesRegex(Denied, "Reopening blocked work requires a reason"):
                self.store.transition(self.item["id"], expected_rev=2, status="open", actor="worker")
            opened = self.store.transition(self.item["id"], expected_rev=2, status="open", actor="worker",
                                           reason="Pinned commit is no longer a branch head")
        self.assertEqual(opened["status"], "open")
        self.assertEqual(open_pages.blocked_liveness(self.store)["total"], 0)

    def test_publication_ci_wait_uses_the_same_adapter_answer(self):
        self.config.vcs["ci_branch"] = "published"
        self.project = Project(self.config, "sample")
        self.store = self.project.work_items
        self.snapshot = snapshot = self.project.snapshots.get()
        self.receipt_for()
        item = self.block(key="publication", wait={"kind": "publication_ci",
            "snapshot_id": snapshot["id"], "checks": ["unit", "lint"]})
        with self.answered("no", REASON) as query:
            row = self.live(item["id"])
            self.assertEqual((row["state"], row["reason"], row["wait_kind"]),
                             ("impossible", REASON, "publication_ci"))
            ready = [r["id"] for r in open_pages.page_ready(self.store, role_name="worker")["items"]]
            self.assertIn(item["id"], ready)
        query.assert_called_with(self.project.config.vcs, SHA)

    def probing_adapter(self):
        """An adapter that checks records.lock from another thread per query."""
        path = self.project.root / "locks" / "records.lock"
        probes = []

        def adapter(settings, sha):
            outcome = {}

            def probe():
                try:
                    with lock(path, blocking=False):
                        outcome["acquired"] = True
                except Busy:
                    outcome["error"] = "Busy"
                except BaseException as exc:
                    outcome["error"] = repr(exc)

            thread = threading.Thread(target=probe)
            thread.start()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive(), "record-lock probe hung")
            probes.append(outcome)
            return {"sha": sha, "answer": "no", "reason": REASON}

        return probes, adapter

    def test_page_ready_adapter_never_holds_records_lock(self):
        probes, adapter = self.probing_adapter()
        with patch("mizu_development.vcs_reads.ci_reachable", side_effect=adapter):
            row = self.live()  # unlocked diagnostic keeps the direct query
            self.assertEqual((row["state"], row["reason"]), ("impossible", REASON))
            page = open_pages.page_ready(self.store, role_name="worker")
        self.assertGreaterEqual(len(probes), 2)
        self.assertEqual(probes, [{"acquired": True}] * len(probes))
        live = page["items"][0]["wait_liveness"]
        self.assertEqual((live["state"], live["reason"]), ("impossible", REASON))

    def test_transition_adapter_never_holds_records_lock(self):
        probes, adapter = self.probing_adapter()
        with patch("mizu_development.vcs_reads.ci_reachable", side_effect=adapter):
            with self.assertRaisesRegex(Denied, "Reopening blocked work requires a reason"):
                self.store.transition(self.item["id"], expected_rev=2, status="open", actor="worker")
            opened = self.store.transition(self.item["id"], expected_rev=2, status="open",
                                           actor="worker", reason="Pinned commit is gone")
        self.assertEqual(opened["status"], "open")
        self.assertTrue(probes)
        self.assertEqual(probes, [{"acquired": True}] * len(probes))
