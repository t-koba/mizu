"""Internal work-item seeds, append-only CAS, evidence and fail-closed reads."""
import concurrent.futures
import copy
import dataclasses
import json
import os
import threading
import unittest
from unittest.mock import patch

from mizu_development import lifecycle, open_pages
from mizu_development.completion import CompletionEvidence
from mizu_development.work_queue_store import QueueWorkStore
from support import (Fixture, corrupt_history_body, corrupt_history_record, fill_history, forget_work_view,
                     history_fingerprint, history_message, history_message_path, history_ordinals,
                     history_record, remove_history_message)
from support import history_write_json as write_json
from mizu.errors import Denied, LimitExceeded, SnapshotConflict
from mizu.fs import PREVIEW_BYTES, canonical
from mizu_development.work_rows import MAX_ROW_BYTES, timestamp_order
from mizu_development.work_bounds import MAX_CURSOR_CHARS, MAX_PAGE_BYTES as MAX_HISTORY_PAGE_BYTES
from mizu_development.work_history import MAX_EVENT_BYTES, MAX_PROJECTION_BYTES


class WorkItemTests(Fixture):
    def setUp(self):
        super().setUp()
        self.store = self.project.work_items
        self.seed = self.store.create(idempotency_key="bounded", title="Bounded lifecycle",
                                      actor="worker")["record"]["work_item"]
        self.item_id = self.seed["id"]
        self.serial = 0

    def ordinals(self):
        """All slots including the immutable seed."""
        return history_ordinals(self.project, self.item_id)

    def change(self, status="doing", expected_rev=1, **kwargs):
        return self.store.transition(self.item_id, expected_rev=expected_rev, status=status,
                                     actor=kwargs.pop("actor", "worker"), **kwargs)

    def bind(self, snapshot, expected_rev=2):
        return self.change("doing", expected_rev=expected_rev,
                           snapshot_id=snapshot["id"])

    def snapshot(self, verification=None, publish=True):
        self.serial += 1
        store = self.project.snapshots
        captured = store.capture_files(self.project.workspace)
        if verification == "valid":
            verification = {"passed": True, "code_digest": captured["code_digest"], "run": "run-1"}
        snapshot = store.create(captured, goal="Goal", state="State", run="run-1", outcome="done",
                                summary=f"Snapshot {self.serial}", verification=verification)
        if publish:
            store.publish(snapshot)
        return snapshot

    def status_readers(self):
        return (self.store.page_open, lambda: open_pages.page(self.store, cursor=None, limit=25),
                lambda: open_pages.page_ready(self.store),
                self.blocked_liveness, lambda: open_pages.opening_pages(
                    self.store, limit=25, role_name="worker", review=True, include_open=True))

    def blocked_liveness(self):
        return open_pages.blocked_liveness(self.store)

    def test_nonterminal_revision_bumps_watched_directory_mtime(self):
        watched = self.project.root / "queues" / "work_history" / "messages"
        old = watched.stat().st_mtime_ns - 1_000_000_000
        os.utime(watched, ns=(old, old))
        self.assertEqual(self.change("doing")["status"], "doing")
        self.assertGreater(watched.stat().st_mtime_ns, old)

    def test_readonly_rebuild_detects_changed_revision_message(self):
        self.change("doing")
        open_pages.page(self.store, limit=100, cursor=None)
        corrupt_history_record(self.project, self.item_id, 2, raw="{")
        # The stored view trusts folded history; a rebuild is the validating
        # audit and never serves the corrupted chain.
        with self.assertRaises(Denied):
            open_pages.page(self.store, limit=100, cursor=None)

    def test_readonly_page_invalidates_projection_on_new_revision(self):
        open_pages.page(self.store, limit=100, cursor=None)
        changed = self.change("doing")
        page = open_pages.page(self.store, limit=100, cursor=None)
        row = next(row for row in page["items"] if row["id"] == self.item_id)
        self.assertEqual((row["status"], row["rev"]), ("doing", changed["rev"]))

    def test_status_projections_skip_superseded_snapshots_and_validate_exact_sources(self):
        self.change("doing")
        historical = self.snapshot("valid")
        self.bind(historical)
        current_snapshot = self.snapshot("valid")
        self.bind(current_snapshot, expected_rev=3)
        blocked = self.change("blocked", expected_rev=4, wait={"kind": "code_change"})
        # Publish new content without mocking get(), also used by binding on Windows.
        (self.project.workspace / "app.py").write_bytes(b"VALUE = 3\n")
        self.snapshot("valid")
        readers = self.status_readers()
        with patch("mizu_development.waits.now", return_value="2030-01-01T00:00:00+00:00"):
            expected = [reader() for reader in readers]
        for page in (*expected[0:4], expected[4][0]):
            self.assertEqual(page["total"], 1)
            row = page["items"][0]
            self.assertEqual((row["id"], row["rev"]), (self.item_id, blocked["rev"]))
            self.assertTrue({"delivery", "snapshot_id", "verification"}.isdisjoint(row))
        self.assertEqual(expected[2]["items"][0]["wait_liveness"]["state"], "due")
        self.assertEqual(expected[3]["items"][0]["state"], "due")
        # Every replayed status row validates the current delivery against its
        # exact manifest: none serves a delivery it could not verify.
        with patch("mizu_development.waits.now", return_value="2030-01-01T00:00:00+00:00"), \
                patch.object(self.store.snapshots, "binding", side_effect=Denied("snapshot unavailable")):
            for reader in readers[:3] + readers[4:]:
                with self.subTest(reader=getattr(reader, "__name__", "page")):
                    with self.assertRaisesRegex(Denied, "snapshot unavailable"):
                        reader()
            self.assertEqual(readers[3]()["diagnostic"], "unreadable")
        # A rebuild validates the current delivery against its exact manifest.
        forget_work_view(self.project.root)
        fresh = QueueWorkStore(self.project)
        with patch.object(fresh.snapshots, "binding", side_effect=Denied("snapshot unavailable")) as get:
            with self.assertRaisesRegex(Denied, "snapshot unavailable"):
                open_pages.page(fresh, limit=100, cursor=None)
            get.assert_called_once_with(current_snapshot["id"])

        with patch.object(self.store.snapshots, "binding", side_effect=Denied("snapshot unavailable")) as get:
            with self.assertRaisesRegex(Denied, "snapshot unavailable"):
                self.change("done", expected_rev=5, snapshot_id=current_snapshot["id"])
            self.assertTrue(get.call_args_list)
            self.assertTrue(all(c.args[0] == current_snapshot["id"] for c in get.call_args_list))
        self.assertEqual(self.store.get(self.item_id), blocked)
        self.assertNotIn(6, self.ordinals())

    def test_reblocking_after_resume_keeps_prior_wait_liveness(self):
        doing = self.change("doing")
        blocked = self.change("blocked", expected_rev=doing["rev"],
                              wait={"kind": "code_change"})
        pending = {"state": "pending", "reason": None}
        with patch("mizu_development.waits.liveness", return_value=pending):
            resumed = self.change("doing", expected_rev=blocked["rev"], reason="Resume")
        self.assertEqual(resumed["status"], "doing")
        terminal = {"state": "terminal", "reason": "the original wait completed"}
        for rebuild in (False, True):
            with self.subTest(rebuild=rebuild):
                if rebuild:
                    forget_work_view(self.project.root)
                with patch("mizu_development.waits.liveness", return_value=terminal) as liveness:
                    with self.assertRaisesRegex(Denied, "Reopen blocked work with a reason"):
                        self.change("blocked", expected_rev=resumed["rev"],
                                    wait={"kind": "code_change"})
                self.assertEqual(liveness.call_args.kwargs["item"]["rev"], blocked["rev"])
        opened = self.change("open", expected_rev=resumed["rev"], reason="Reopen the wait")
        forget_work_view(self.project.root)
        with patch("mizu_development.waits.liveness", return_value=terminal) as liveness:
            reblocked = self.change("blocked", expected_rev=opened["rev"],
                                    wait={"kind": "code_change"})
        self.assertEqual(reblocked["status"], "blocked")
        liveness.assert_not_called()

    def test_status_projections_still_validate_delivery_and_transition_fields(self):
        self.change("doing")
        self.bind(self.snapshot("valid"))
        binding = history_record(self.project, self.item_id, 3)
        corruptions = [dict(binding, title="Rewritten seed"),
                       dict(binding, transition={"from": "open", "to": "doing"}),
                       dict(binding, unexpected=True)]
        for field, value in (("code_digest", "not-a-digest"), ("code_digest", None),
                             ("code_digest", "0" * 64), ("snapshot_id", "invalid"),
                             ("binding_rev", 2), ("scope_digest", "0" * 64)):
            corruptions.append({**binding, "delivery": {**binding["delivery"], field: value}})
        for index, corrupt in enumerate(corruptions):
            corrupt_history_record(self.project, self.item_id, 3, record=corrupt)
            for reader in self.status_readers():
                with self.subTest(corruption=index, reader=reader.__name__):
                    if reader == self.blocked_liveness:
                        result = reader()
                        self.assertEqual(result["diagnostic"], "unreadable")
                        self.assertIsNone(result["total"])
                        self.assertFalse(result["coverage_complete"])
                    else:
                        with self.assertRaises(Denied):
                            reader()
        mismatch = {**binding, "delivery": {**binding["delivery"], "code_digest": "0" * 64}}
        corrupt_history_record(self.project, self.item_id, 3, record=mismatch)
        with self.assertRaisesRegex(Denied, "Delivery does not match its immutable snapshot"):
            open_pages.page(self.store, cursor=None, limit=100)
        corrupt_history_record(self.project, self.item_id, 3, record=binding)
        # The newest transition is checked too, not just the binding revision.
        latest = self.change("doing", expected_rev=3, scope="Revised", reason="Recheck newest")
        corrupt_history_record(self.project, self.item_id, 4, record={**latest, "rev": 3})
        with self.assertRaises(Denied):
            open_pages.page(self.store, cursor=None, limit=100)

    def test_history_message_has_expected_queue_envelope(self):
        from mizu_development.work_history import HISTORY_QUEUE, history_id
        message = history_message(self.project, self.item_id, 1)
        self.assertEqual(message["queue"], HISTORY_QUEUE)
        self.assertEqual(message["id"], history_id(self.item_id, 1))
        self.assertEqual(message["author"], "host")
        self.assertEqual(set(message["body"]), {"item", "ordinal", "record"})

    def test_explain_pages_seed_and_terminal_done_evidence(self):
        self.change("doing", reason="Started")
        snapshot = self.snapshot("valid")
        self.bind(snapshot)
        self.change("done", expected_rev=3, reason="Verified", snapshot_id=snapshot["id"])

        first = self.store.explain(self.item_id, limit=2)
        self.assertEqual(first["item"]["status"], "done")
        self.assertEqual(first["item"]["rev"], 4)
        self.assertEqual(first["history_total"], 4)
        self.assertEqual(first["cursor"], 0)
        self.assertEqual([record["rev"] for record in first["history"]], [1, 2])
        self.assertEqual(first["next_cursor"], 2)
        self.assertTrue(first["truncated"])
        second = self.store.explain(self.item_id, after_rev=first["next_cursor"], limit=2)
        self.assertEqual([record["rev"] for record in second["history"]], [3, 4])
        self.assertIsNone(second["next_cursor"])
        self.assertFalse(second["truncated"])
        self.assertEqual(second["history"][1]["reason"], "Verified")
        self.assertEqual(second["history"][1]["snapshot_id"], snapshot["id"])
        self.assertEqual(second["history"][1]["verification"], snapshot["verification"])

    def test_explain_validates_current_and_selected_snapshot_evidence_only(self):
        self.change("doing")
        snapshots = []
        for index in range(3):
            snapshot = self.snapshot("valid")
            self.bind(snapshot, expected_rev=2 + index)
            snapshots.append(snapshot)
        current = self.store.get(self.item_id)
        while current["rev"] < 17:
            current = self.change("open" if current["status"] == "doing" else "doing",
                                  expected_rev=current["rev"])

        with patch.object(self.store.snapshots, "binding", wraps=self.store.snapshots.binding) as get:
            first = self.store.explain(self.item_id, after_rev=0, limit=1)
            self.assertEqual([row["rev"] for row in first["history"]], [1])
            self.assertEqual(first["next_cursor"], 1)
            get.assert_called_once_with(snapshots[2]["id"])
        seed_page = self.store.explain(self.item_id, after_rev=first["next_cursor"], limit=1)
        self.assertEqual([row["rev"] for row in seed_page["history"]], [2])

        with patch.object(self.store.snapshots, "binding", wraps=self.store.snapshots.binding) as get:
            selected = self.store.explain(self.item_id, after_rev=2, limit=2)
            self.assertEqual([row["rev"] for row in selected["history"]], [3, 4])
            self.assertEqual(get.call_count, 3)
            self.assertEqual({call.args[0] for call in get.call_args_list},
                             {snapshot["id"] for snapshot in snapshots})

        with patch.object(self.store.snapshots, "binding", wraps=self.store.snapshots.binding) as get:
            repeated = self.store.explain(self.item_id, after_rev=4, limit=3)
            self.assertEqual([row["rev"] for row in repeated["history"]], [5, 6, 7])
            get.assert_called_once_with(snapshots[2]["id"])

        # A corrupt snapshot outside the returned history page is skipped;
        # selecting its delivery makes the same file fail closed.
        old_snapshot_path = (self.project.root / "snapshots"
                             / f"{snapshots[0]['id']}.json")
        old_snapshot = json.loads(old_snapshot_path.read_text())
        corrupt_snapshot = dict(old_snapshot, summary="tampered")
        write_json(old_snapshot_path, corrupt_snapshot)
        with patch.object(self.store.snapshots, "binding", wraps=self.store.snapshots.binding) as get:
            page = self.store.explain(self.item_id, after_rev=3, limit=1)
            self.assertEqual([row["rev"] for row in page["history"]], [4])
            self.assertNotIn(snapshots[0]["id"], {call.args[0] for call in get.call_args_list})
        with self.assertRaises(Denied):
            self.store.explain(self.item_id, after_rev=2, limit=1)
        write_json(old_snapshot_path, old_snapshot)

        # A valid-format mismatch in an unselected historical binding does not
        # poison a page that returns later evidence, but is rejected if selected.
        old = history_record(self.project, self.item_id, 3)
        old["delivery"]["code_digest"] = "0" * 64
        corrupt_history_record(self.project, self.item_id, 3, record=old)
        with patch.object(self.store.snapshots, "binding", wraps=self.store.snapshots.binding) as get:
            page = self.store.explain(self.item_id, after_rev=3, limit=1)
            self.assertEqual([row["rev"] for row in page["history"]], [4])
            self.assertEqual({call.args[0] for call in get.call_args_list},
                             {snapshots[1]["id"], snapshots[2]["id"]})
        with self.assertRaisesRegex(Denied, "Delivery does not match its immutable snapshot"):
            self.store.explain(self.item_id, after_rev=2, limit=1)

    def test_explain_reads_dropped_terminal_item_and_preserves_reason(self):
        dropped = self.change("dropped", reason="No longer needed")
        view = self.store.explain(self.item_id)
        self.assertEqual(view["item"]["status"], "dropped")
        self.assertEqual(view["item"]["rev"], 2)
        self.assertEqual([row["rev"] for row in view["history"]], [1, 2])
        self.assertEqual(view["history"][1], dropped)
        self.assertEqual(view["history"][1]["reason"], "No longer needed")
        self.assertIsNone(view["next_cursor"])

    def test_explain_rejects_bad_id_cursor_and_limit(self):
        for item_id, after_rev, limit in (("wi_bad", 0, 25), (self.item_id, -1, 25),
                                          (self.item_id, True, 25), (self.item_id, 2, 25),
                                          (self.item_id, 257, 25), (self.item_id, 0, 0),
                                          (self.item_id, 0, 101)):
            with self.assertRaises(Denied):
                self.store.explain(item_id, after_rev=after_rev, limit=limit)

    def test_explain_byte_bound_still_replays_unreturned_chain(self):
        current = self.seed
        for index in range(10):
            target = "doing" if current["status"] != "doing" else "open"
            current = self.store.transition(
                self.item_id, expected_rev=current["rev"], status=target, actor="worker",
                reason=f"revision-{index}-" + "r" * 100000)
        page = self.store.explain(self.item_id, limit=100)
        self.assertEqual(page["item"]["rev"], 11)
        self.assertTrue(page["truncated"])
        self.assertIsNotNone(page["next_cursor"])
        self.assertEqual([row["rev"] for row in page["history"]],
                         list(range(1, page["next_cursor"] + 1)))
        self.assertLessEqual(len(canonical(page)), MAX_HISTORY_PAGE_BYTES)

        # This final revision lies beyond the retained page. A by-ID read must
        # still replay it and reject the broken chain rather than return a page.
        corrupt_history_record(self.project, self.item_id, 11,
                               lambda row: {**row, "actor": "invalid actor"})
        with self.assertRaises(Denied):
            self.store.explain(self.item_id, limit=100)

    def test_projection_is_byte_bounded(self):
        event = self.change(reason="r" * (PREVIEW_BYTES - 2048))
        view = self.store.projection(self.item_id)
        self.assertEqual(view["item"], event)
        self.assertLessEqual(len(canonical(view)), MAX_PROJECTION_BYTES)

    def test_stale_and_invalid_revisions_write_nothing(self):
        self.change()
        original = history_message_path(self.project, self.item_id, 2).read_bytes()
        for revision in (1, 0, -1, True, False, 2.0, "2", None):
            with self.subTest(revision=revision), self.assertRaises(Denied):
                self.change("open", expected_rev=revision)
        self.assertEqual(self.ordinals(), [1, 2])
        self.assertEqual(history_message_path(self.project, self.item_id, 2).read_bytes(), original)

    def test_done_rejects_missing_unpublished_unverified_failed_and_mismatched_evidence(self):
        candidates = [None, "bad", "f" * 64, self.snapshot("valid", publish=False)["id"],
                      self.snapshot()["id"], self.snapshot({"passed": False, "code_digest": "a" * 64})["id"],
                      self.snapshot({"passed": True, "code_digest": "a" * 64})["id"],
                      self.snapshot({"passed": 1, "code_digest": self.project.snapshots.get()["code_digest"]})["id"]]
        for sid in candidates:
            with self.subTest(sid=sid), self.assertRaises(Denied):
                self.change("done", snapshot_id=sid)
        self.assertEqual(self.ordinals(), [1])

    def test_done_binds_the_published_tree_that_carries_the_delivery(self):
        self.change("doing", reason="Start the work item")
        snapshot = self.snapshot("valid")
        presented = self.project.snapshots.capture_files(self.project.workspace)["code_digest"]
        self.bind(snapshot)
        completed = self.change("done", expected_rev=3, snapshot_id=snapshot["id"], reason="Verified")
        self.assertEqual(completed["delivered_tree"], presented)
        self.assertEqual(completed["delivered_tree"], snapshot["code_digest"])
        self.assertEqual(self.store.get(self.item_id)["delivered_tree"], presented)

    def test_done_binds_snapshot_in_same_call_without_prior_binding(self):
        self.change("doing", reason="Start the work item")
        snapshot = self.snapshot("valid")
        # Moving the workspace does not establish an item delivery binding;
        # the done call itself appends the doing-to-doing binding revision.
        (self.project.workspace / "app.py").write_bytes(b"VALUE = 3\n")
        completed = self.change("done", expected_rev=2, snapshot_id=snapshot["id"])
        self.assertEqual(completed["status"], "done")
        self.assertEqual(completed["rev"], 4)
        self.assertEqual(completed["delivery"]["binding_rev"], 3)
        self.assertEqual(completed["delivered_tree"], snapshot["code_digest"])
        self.assertEqual(self.ordinals(), [1, 2, 3, 4])

    def test_done_accepts_an_older_published_snapshot_carrying_the_same_tree(self):
        self.change("doing", reason="Start the work item")
        older = self.snapshot("valid")
        newer = self.snapshot("valid")
        self.assertEqual(older["code_digest"], newer["code_digest"])
        self.assertNotEqual(older["id"], newer["id"])
        self.bind(older)
        completed = self.change("done", expected_rev=3, snapshot_id=older["id"])
        self.assertEqual(completed["delivered_tree"], older["code_digest"])

    def test_standalone_store_has_no_implicit_completion_contract(self):
        project = copy.copy(self.project)
        project.config = dataclasses.replace(self.project.config, completion_evidence=CompletionEvidence())
        store = QueueWorkStore(project)
        snapshot = self.snapshot("valid")
        with self.assertRaisesRegex(Denied, "Unknown completion contract"):
            store.transition(self.item_id, expected_rev=1, status="done", actor="worker",
                             snapshot_id=snapshot["id"])
        self.assertEqual(self.ordinals(), [1])

    def test_done_record_must_name_the_tree_its_snapshot_carries(self):
        snapshot = self.snapshot("valid")
        self.change()
        self.bind(snapshot)
        completed = self.change("done", expected_rev=3, snapshot_id=snapshot["id"])
        tampered = copy.deepcopy(completed)
        tampered["delivered_tree"] = "a" * 64
        corrupt_history_record(self.project, self.item_id, 4, record=tampered)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)

    def test_done_requires_retained_history_not_just_an_existing_manifest(self):
        old = self.snapshot("valid")
        self.project.snapshots.history_index = 1
        self.snapshot("valid")
        self.assertEqual(self.project.snapshots.get(old["id"]), old)
        with self.assertRaises(Denied):
            self.change("done", snapshot_id=old["id"])
        self.assertEqual(self.ordinals(), [1])

    def test_sibling_snapshot_conflict_preserves_winner_and_done_evidence(self):
        snapshots = self.project.snapshots
        base = snapshots.get()
        self.change("doing", reason="Start the work item")
        captured = snapshots.capture_files(self.project.workspace)

        def candidate(goal, state, outcome, summary, run):
            verification = {"passed": True, "code_digest": captured["code_digest"], "run": run}
            return snapshots.create(
                captured, goal=goal, state=state, run=run, outcome=outcome,
                summary=summary, verification=verification, parent=base["id"])

        winner = candidate("Winning goal", "Winning state", "continue", "Winning summary", "winner-run")
        loser = candidate("Losing goal", "Losing state", "wait", "Losing summary", "loser-run")
        self.assertEqual(winner["parent"], base["id"])
        self.assertEqual(loser["parent"], base["id"])
        self.assertNotEqual(winner["id"], loser["id"])
        self.assertEqual(winner["verification"], {
            "passed": True, "code_digest": winner["code_digest"], "run": "winner-run"})
        self.assertEqual(loser["verification"], {
            "passed": True, "code_digest": loser["code_digest"], "run": "loser-run"})
        self.assertNotEqual(winner["verification"], loser["verification"])

        snapshots.publish(winner)
        winner_history = snapshots._history_ids()
        self.assertEqual(snapshots.get(), winner)
        with self.assertRaises(SnapshotConflict):
            snapshots.publish(loser)
        current = snapshots.get()
        self.assertEqual(current, winner)
        self.assertEqual(snapshots._history_ids(), winner_history)
        self.assertEqual(
            {key: current[key] for key in ("goal", "state", "outcome", "summary", "verification")},
            {key: winner[key] for key in ("goal", "state", "outcome", "summary", "verification")})

        with self.assertRaises(Denied):
            self.change("done", expected_rev=2, snapshot_id=loser["id"])
        self.assertEqual(self.store.get(self.item_id)["status"], "doing")
        self.bind(winner)
        completed = self.change("done", expected_rev=3, snapshot_id=winner["id"])
        self.assertEqual(completed["snapshot_id"], winner["id"])
        self.assertEqual(completed["verification"], winner["verification"])
        self.assertNotEqual(completed["verification"], loser["verification"])

    def test_done_validates_manifest_and_copies_stored_verification(self):
        bad = self.snapshot("valid")
        path = self.project.snapshots.root / "snapshots" / f"{bad['id']}.json"
        write_json(path, {**bad, "summary": "tampered"})
        with self.assertRaises(Denied):
            self.change("done", snapshot_id=bad["id"])
        write_json(path, bad)
        self.change()
        # Retained published history, not just the moving head, is allowed.
        self.snapshot()
        self.bind(bad)
        completed = self.change("done", expected_rev=3, snapshot_id=bad["id"], reason="Verified fix")
        self.assertIsNone(completed["holder"])
        self.assertEqual(completed["snapshot_id"], bad["id"])
        self.assertEqual(completed["verification"], bad["verification"])
        self.project.snapshots.history_index = 1
        self.snapshot()
        self.assertEqual(self.store.get(self.item_id), completed)
        for status in ("open", "doing", "blocked", "done", "dropped"):
            with self.subTest(status=status), self.assertRaises(Denied):
                self.change(status, expected_rev=4, reason="Reopen")
        self.assertEqual(self.ordinals(), [1, 2, 3, 4])

    def test_reconstruction_rejects_completion_copy_mismatched_to_snapshot(self):
        snapshot = self.snapshot("valid")
        self.change()
        self.bind(snapshot)
        completed = self.change("done", expected_rev=3, snapshot_id=snapshot["id"])
        tampered = copy.deepcopy(completed)
        tampered["verification"]["code_digest"] = "a" * 64
        corrupt_history_record(self.project, self.item_id, 4, record=tampered)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        # The actual manifest is also revalidated on reconstruction.
        corrupt_history_record(self.project, self.item_id, 4, record=completed)
        manifest = self.project.snapshots.root / "snapshots" / f"{snapshot['id']}.json"
        saved = json.loads(manifest.read_bytes())
        for evidence in ({**saved, "summary": "tampered"}, None):
            if evidence is None:
                manifest.unlink()
            else:
                write_json(manifest, evidence)
            for reader in (lambda: self.store.get(self.item_id),
                           lambda: self.store.explain(self.item_id, limit=1)):
                with self.subTest(evidence=evidence is not None, reader=reader), self.assertRaises(Denied):
                    reader()
        write_json(manifest, saved)
        self.assertEqual(self.store.get(self.item_id), completed)

    def test_drop_requires_nonempty_reason_and_is_terminal(self):
        for reason in (None, "", " \n", 1):
            with self.subTest(reason=reason), self.assertRaises(Denied):
                self.change("dropped", reason=reason)
        self.assertEqual(self.ordinals(), [1])
        dropped = self.change("dropped", reason="Superseded by a smaller goal")
        self.assertIsNone(dropped["holder"])
        self.assertEqual(dropped["reason"], "Superseded by a smaller goal")
        self.assertEqual(self.store.get(self.item_id), dropped)
        for status in ("open", "doing", "blocked", "done", "dropped"):
            with self.subTest(status=status), self.assertRaises(Denied):
                self.change(status, expected_rev=2, reason="Another decision")

    def test_invalid_status_actor_and_irrelevant_evidence_do_not_write(self):
        for args in ({"status": "open"}, {"status": "unknown"}, {"status": None},
                     {"actor": "../worker"}, {"actor": None}, {"reason": 1},
                     {"wait": {"kind": "unknown"}}, {"snapshot_id": self.project.snapshots.get()["id"]}):
            with self.subTest(args=args), self.assertRaises(Denied):
                self.change(**args)
        self.assertEqual(self.ordinals(), [1])

    def test_oversized_transition_writes_nothing(self):
        with self.assertRaises(LimitExceeded):
            self.change(reason="x" * PREVIEW_BYTES)
        self.assertEqual(self.ordinals(), [1])

    def test_status_reads_blocked_work_from_one_scan(self):
        from mizu_development import open_pages
        from mizu_development.open_pages import BlockedSelection
        with patch.object(open_pages, "page", wraps=open_pages.page) as scan:
            status = self.project.status()
        scan.assert_called_once()
        self.assertIsInstance(scan.call_args.kwargs["selection"], BlockedSelection)
        self.assertEqual(status["blocked_work"]["total"], 0)

    def test_history_gap_bad_ordinal_malformed_and_oversized_events_fail_closed(self):
        event = self.change()
        mutations = [{**event, "rev": True}, {**event, "rev": 3}, {**event, "title": "changed"},
                     {**event, "holder": None}, {**event, "transition": {}},
                     {**event, "origin": "changed origin"},
                     {**event, "status": "blocked", "wait": {}}, {"rev": 2}, []]
        for record in mutations:
            with self.subTest(record=record):
                corrupt_history_record(self.project, self.item_id, 2, record=record)
                with self.assertRaises(Denied):
                    self.store.get(self.item_id)
                with self.assertRaises(Denied):
                    self.change("open", expected_rev=2)
        corrupt_history_record(self.project, self.item_id, 2, record={**event, "reason": "x" * MAX_EVENT_BYTES})
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        corrupt_history_record(self.project, self.item_id, 2, record=event)

        # A later revision cannot substitute for its missing immutable seed.
        seed_path = history_message_path(self.project, self.item_id, 1)
        seed_bytes = seed_path.read_bytes()
        remove_history_message(self.project, self.item_id, 1)
        corrupt_history = history_fingerprint(self.project)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        with self.assertRaises(Denied):
            self.change("dropped", expected_rev=2, reason="Abandon")
        with self.assertRaises(Denied):
            self.store.audit(repair=True)
        self.assertEqual(history_fingerprint(self.project), corrupt_history)
        seed_path.write_bytes(seed_bytes)
        forget_work_view(self.project.root)
        self.assertEqual(self.store.get(self.item_id), event)

        corrupt_history_body(self.project, self.item_id, 2, lambda body: {**body, "ordinal": 3})
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        remove_history_message(self.project, self.item_id, 2)
        with self.assertRaises(Denied):
            self.change("open", expected_rev=2)

    def test_history_and_current_projection_remain_usable_after_many_revisions(self):
        template = self.change()
        fill_history(self.project.work_items, template, 300)
        self.change("doing", expected_rev=299, scope="Long-lived item")
        current = self.change("open", expected_rev=300, scope="Latest state")
        self.assertEqual(current["rev"], 301)
        self.assertEqual(self.ordinals(), list(range(1, 302)))

        # The materialized current view serves point reads without replaying
        # the full chain; a by-ID page reads only its cursor predecessor and
        # the two requested records.
        self.assertEqual(self.store.current(self.item_id), current)
        with patch.object(self.store, "_iter_chain", side_effect=AssertionError("full replay")):
            self.assertEqual(self.store.get(self.item_id), current)
            with patch.object(self.store, "_history_record", wraps=self.store._history_record) as read:
                page = self.store.explain(self.item_id, after_rev=299, limit=2)
                self.assertEqual([row["rev"] for row in page["history"]], [300, 301])
                self.assertEqual(page["history_total"], 301)
                self.assertLessEqual(read.call_count, 4)

        self.assertTrue(self.store.audit()["consistent"])

        with (patch.object(self.store, "_iter_chain", side_effect=AssertionError("full replay")),
              patch.object(self.store, "_history_record", wraps=self.store._history_record) as read):
            current = self.store.transition(self.item_id, expected_rev=current["rev"],
                                            status="doing", actor="worker")
            self.assertEqual(current["rev"], 302)
            self.assertLessEqual(read.call_count, 6)
        with (patch.object(self.store, "_iter_chain", side_effect=AssertionError("full replay")),
              patch.object(self.store, "_history_record", wraps=self.store._history_record) as read):
            with self.assertRaisesRegex(Denied, "Work item changed"):
                self.store.transition(self.item_id, expected_rev=301, status="open",
                                      actor="worker", reason="stale request")
            self.assertLessEqual(read.call_count, 6)

    def test_done_rebinds_an_older_delivery_after_many_revisions(self):
        older = self.snapshot("valid")
        final = self.snapshot("valid")
        self.change("doing", expected_rev=1)
        bound = self.change("doing", expected_rev=2, snapshot_id=older["id"])
        template = self.change("doing", expected_rev=3, scope="Continue work")
        fill_history(self.project.work_items, template, 300)
        current = self.change("doing", expected_rev=299, scope="Final work")
        self.assertEqual((current["rev"], current["delivery"]["snapshot_id"]),
                         (300, older["id"]))

        done = self.change("done", expected_rev=300, snapshot_id=final["id"], reason="Delivered")
        self.assertEqual(done["rev"], 302)
        self.assertEqual(done["snapshot_id"], final["id"])
        self.assertEqual(done["delivery"]["snapshot_id"], final["id"])
        self.assertEqual(self.store.get(self.item_id), done)
        self.assertTrue(self.store.audit()["consistent"])

    def symlink(self, target, link, **kwargs):
        try:
            os.symlink(target, link, **kwargs)
        except (OSError, NotImplementedError):
            self.skipTest("Symlink creation unavailable")

    def test_interrupted_transition_recovers_from_publish_intent(self):
        intent = self.project.root / "queues/intent.json"
        with patch("mizu.kernel.QueueStore._publish", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self.change()
        pending = json.loads(intent.read_bytes())["message"]
        from mizu_development.work_history import _decode_history
        self.assertEqual(self.store.get(self.item_id), _decode_history(pending["body"]))
        self.assertFalse(intent.exists())
        self.assertEqual(self.ordinals(), [1, 2])

    def test_symlink_intent_fails_closed(self):
        target = self.project.root / "saved-intent"
        target.write_bytes(b"outside")
        self.symlink(target, self.project.root / "queues/intent.json")
        forget_work_view(self.project.root)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        self.assertEqual(target.read_bytes(), b"outside")

    def test_symlink_transition_fails_closed(self):
        self.change()
        path = history_message_path(self.project, self.item_id, 2)
        target = self.project.root / "saved-transition.json"
        path.rename(target)
        self.symlink(target, path)
        forget_work_view(self.project.root)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        with self.assertRaises(Denied):
            self.change("open", expected_rev=2)

    def test_symlink_history_directory_fails_closed(self):
        target = self.project.root / "other-items"
        target.mkdir()
        directory = history_message_path(self.project, self.item_id, 1).parent
        directory.rename(self.project.root / "saved-messages")
        self.symlink(target, directory, target_is_directory=True)
        forget_work_view(self.project.root)
        with self.assertRaises(Denied):
            self.store.get(self.item_id)
        with self.assertRaises(Denied):
            self.change()
        self.assertEqual(list(target.iterdir()), [])

    def test_page_open_validates_cursor_and_exact_integer_limit(self):
        for cursor in ("", "wi_" + "A" * 32, "../anything", 1, True,
                       "wi1|finished|2030-01-01T00:00:00+00:00|wi_" + "f" * 32,
                       "x" * (MAX_CURSOR_CHARS + 1)):
            with self.subTest(cursor=cursor), self.assertRaises(Denied):
                self.store.page_open(cursor=cursor)
        for limit in (0, -1, 101, True, False, 1.0, "2", None):
            with self.subTest(limit=limit), self.assertRaises(Denied):
                self.store.page_open(limit=limit)
        self.assertEqual(self.store.page_open(limit=1)["items"][0]["id"], self.item_id)
        future = f"wi1|open|{timestamp_order('9999-12-31T23:59:59+00:00')}|wi_" + "f" * 32
        self.assertEqual(self.store.page_open(cursor=future, limit=100)["items"], [])

    def test_page_open_includes_blocked_wait_and_bounded_reason(self):
        # Control characters expand when escaped in the canonical JSON row;
        # the documented row bound accommodates the full byte-capped preview.
        reason = "\x01" * 1200
        self.change("blocked", reason=reason,
                    wait={"kind": "code_change"})
        page = self.store.page_open()
        row = next(row for row in page["items"] if row["id"] == self.item_id)
        self.assertEqual(row["wait"], {"kind": "code_change", "digest": self.project.snapshots.get()["code_digest"]})
        self.assertEqual(len(row["reason_preview"].encode("utf-8")), 1024)
        self.assertTrue(row["reason_truncated"])
        self.assertLessEqual(len(canonical(row)), MAX_ROW_BYTES)

    def test_concurrent_same_revision_has_one_winner(self):
        barrier = threading.Barrier(2)

        def attempt(actor):
            store = QueueWorkStore(self.project)
            barrier.wait(timeout=5)
            try:
                return store.transition(self.item_id, expected_rev=1, status="doing", actor=actor)
            except Denied:
                return None

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(attempt, ("worker", "reviewer")))
        winners = [result for result in results if result is not None]
        self.assertEqual(len(winners), 1)
        self.assertEqual(self.store.get(self.item_id), winners[0])
        self.assertEqual(self.ordinals(), [1, 2])


    def test_continued_doing_keeps_the_first_doing_since(self):
        with patch("mizu_development.lifecycle.now",
                   side_effect=["2031-01-01T00:00:00+00:00",
                                "2031-01-02T00:00:00+00:00"]):
            first = self.change("doing")
            second = self.change("doing", expected_rev=2, scope="continued scope",
                                 reason="scope change while held")
        self.assertEqual(first["updated_at"], "2031-01-01T00:00:00+00:00")
        self.assertEqual(second["updated_at"], "2031-01-02T00:00:00+00:00")
        fresh = QueueWorkStore(self.project)
        page = open_pages.page(fresh, limit=100, cursor=None)
        row = next(row for row in page["items"] if row["id"] == self.item_id)
        self.assertEqual((row["status"], row["rev"]), ("doing", 3))
        self.assertEqual(row["doing_since"], first["updated_at"])
        self.assertNotIn("doing_stale", row)

    def test_blocked_wait_replays_exactly(self):
        self.change("doing")
        self.store.transition(self.item_id, expected_rev=2, status="blocked", actor="worker",
                              reason="Wait for evidence",
                              wait={"kind": "code_change"})
        expected = self.store.get(self.item_id)
        fresh = QueueWorkStore(self.project)
        page = open_pages.page(fresh, limit=100, cursor=None)
        row = next(row for row in page["items"] if row["id"] == self.item_id)
        self.assertEqual((row["status"], row["rev"]), ("blocked", 3))
        self.assertEqual(row["wait"], expected["wait"])
        self.assertIsNone(row["doing_since"])
        self.assertIsNone(row["doing_age_seconds"])
        self.assertNotIn("doing_stale", row)

    def test_view_invalidated_by_new_transition(self):
        self.change("doing")
        first = open_pages.page(self.store, limit=100, cursor=None)
        self.assertEqual(next(row for row in first["items"] if row["id"] == self.item_id)["status"], "doing")
        self.store.transition(self.item_id, expected_rev=2, status="open", actor="worker", reason="pause")
        second = open_pages.page(self.store, limit=100, cursor=None)
        row = next(row for row in second["items"] if row["id"] == self.item_id)
        self.assertEqual((row["status"], row["rev"]), ("open", 3))

    def test_absent_view_reads_exactly(self):
        self.change("doing")
        (self.project.root / "work-view.json").unlink(missing_ok=True)
        fresh = QueueWorkStore(self.project)
        page = open_pages.page(fresh, limit=100, cursor=None)
        row = next(row for row in page["items"] if row["id"] == self.item_id)
        self.assertEqual((row["status"], row["rev"]), ("doing", 2))
        self.assertEqual(fresh.get(self.item_id)["status"], "doing")

if __name__ == "__main__":
    unittest.main()
