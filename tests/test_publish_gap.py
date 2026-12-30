"""Real publisher and request journals, offline adapter double."""
import dataclasses
import json
import time
from unittest.mock import patch

from support import ci_binding, Fixture
from test_ci_requests import adapter_settings, ci_driver, runs
from mizu_development.ci_observation import POLL_STATE_FILE
from mizu_development.ci_requests import CiRequests, request_id
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import safe_read, write_json
from mizu_development.publication import ObsoletePublicationKeyIndex, Publication
from mizu_development.ci_opening import publish_gap_fact
from mizu.unit_prompts import prompt_for, prompt_delta_for


def by_branch(fact, branch):
    return next(row for row in fact["branches"] if row["branch"] == branch)


class PublishGapTests(Fixture):
    def setUp(self):
        super().setUp()
        self.cache()

    def cache(self, *, failures=None, successes=None):
        write_json(self.project.root / POLL_STATE_FILE, {
            "last_poll": time.time(), "last_poll_ok": True,
            "failures": failures or {}, "successes": successes or {}})

    def opening(self, capability="vcs_request", branch="main", sha="a" * 40):
        role = dataclasses.replace(self.config.roles["worker"], capabilities=(capability, "finish"))
        settings = adapter_settings(runs(sha), ci_branch=branch,
                                    poll_enabled=True, poll_interval_seconds=300)
        self.config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": role},
                                          vcs=settings,
                                          drivers={**self.config.drivers,
                                                   "ci_dispatch": ci_driver(settings)})
        return self.context()

    def publish(self, letter, stamp, branch="main", bound=True, line="continue"):
        snaps = self.project.snapshots
        (self.project.workspace / "app.py").write_text(letter)
        snap = snaps.create(snaps.capture_files(self.project.workspace), goal="Goal", state="",
                            run="offline", outcome="wait", summary=letter)
        snaps.publish(snap)
        if stamp is None:
            return
        lines = self.__dict__.setdefault("_lines", {})
        if line == "continue":
            assertion = {"branch_parent": lines.get(branch)}
        elif line == "start":
            assertion = {"branch_parent": None}
        elif line == "unrecorded":
            assertion = {}
        else:  # An explicit, possibly wrong, earlier publication.
            assertion = {"branch_parent": line}
        with patch("mizu_development.publication.now", return_value=f"2026-01-01T00:00:0{stamp}+00:00"):
            receipt = Publication.record_external(
                self.project.root, branch=branch, published_sha=letter * 40,
                code_digest=snap["code_digest"], approval="approval",
                projection=public_source_identity(snap["files"]), snapshots=snaps,
                snapshot_id=snap["id"] if bound else None, **assertion)
        lines[branch] = receipt["publication_id"]
        return receipt

    def dispatch(self, receipt):
        self.opening(sha=receipt["published_sha"]).handle("vcs_request", {
            "publication_id": receipt["publication_id"], "workflows": ["ci"]})

    def test_receipt_order_is_the_branch_history_and_exact_head(self):
        first = self.publish("a", 1)
        self.assertEqual(by_branch(publish_gap_fact(self.opening()), "main")["gap"], 1)
        self.dispatch(first)
        near = self.publish("b", 2)
        self.assertEqual(near["schema"], 5)
        self.dispatch(near)
        first_c = self.publish("c", 3)
        second_c = self.publish("c", 4)  # A second source snapshot published at the same SHA.
        head = self.publish("d", 5)
        other = self.publish("e", 6, "other")
        self.dispatch(other)
        self.cache(successes={
            "main": [{"sha": "b" * 40, "check": "ci", "run": "observed"}],
            "other": [{"sha": "d" * 40, "check": "ci", "run": "unrelated"}]})
        fact = json.loads(prompt_for(self.opening()))["publish_gap"]
        self.assertEqual(fact["trust"], "recorded-local-untrusted")
        main = by_branch(fact, "main")
        self.assertEqual(main["branch"], "main")
        self.assertEqual(main["ancestor"]["snapshot_id"], near["snapshot_id"])
        self.assertEqual(main["gap"], 3)
        self.assertEqual([row["publication_id"] for row in main["pending"]],
                         [r["publication_id"] for r in (head, second_c, first_c)])
        self.assertEqual(main["observed_checks"],
                         [{"check": "ci", "result": "success", "run_id": "observed"}])
        self.assertEqual(main["workflows"][0]["result"], "unknown")  # no terminal conclusion
        # The sibling branch is isolated: its own head already ran.
        self.assertEqual(by_branch(fact, "other")["gap"], 0)
        for group, check, run in (("successes", "ci", "run-1"),
                                  ("failures", "ci", "run-1"),
                                  ("successes", "other", "run-1"),
                                  ("successes", "ci", None)):
            row = {"sha": "b" * 40, "check": check}
            if run:
                row["run"] = run
            self.cache(**{group: {"main": [row]}})
            fact = json.loads(prompt_delta_for(self.opening()))["publish_gap"]
            main = by_branch(fact, "main")
            # An observed check never decides a workflow result.
            self.assertEqual(main["workflows"][0]["result"], "unknown")
            self.assertEqual(main["observed_checks"][0]["check"], check)
            self.assertEqual(main["observed_checks"][0].get("run_id"), run)
        # The request record's own terminal conclusion is the workflow result.
        ledger = CiRequests(self.project.root)
        batch, = ledger.exact_batches(other["publication_id"], other["published_sha"])
        ledger.observe(batch, {"runs": [{"run_id": "run-1", "sha": other["published_sha"],
                                        "status": "completed", "conclusion": "failure"}]})
        other_row = by_branch(publish_gap_fact(self.opening()), "other")
        self.assertEqual(other_row["workflows"][0]["result"], "failure")
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=1))
        self.assertIsNone(by_branch(publish_gap_fact(self.opening()), "main")["gap"])
        self.dispatch(head)
        pub, sha = head["publication_id"], head["published_sha"]
        batch, = CiRequests(self.project.root).exact_batches(pub, sha)
        CiRequests(self.project.root).observe(batch, {
            "runs": [{"run_id": "run-1", "sha": sha, "status": "completed",
                      "conclusion": "success"}]})
        identity = request_id(pub, sha, ["other"])
        CiRequests(self.project.root).mark_dispatch(identity, {
            **ci_binding(identity, pub), "sha": sha, "workflows": ["other"],
            "dispatched_at": "2026-01-02T00:00:00+00:00", "attempt": 1, "covered": []})
        for builder in (prompt_for, prompt_delta_for):
            for cap in ("vcs_publish", "vcs_request"):
                exact = by_branch(json.loads(builder(self.opening(cap)))["publish_gap"], "main")
                self.assertEqual((exact["gap"], exact["pending"]), (0, []))
                self.assertEqual(exact["workflows"][0]["run_id"], "run-1")
                self.assertEqual(exact["workflows"][0]["result"], "success")
            self.assertIsNone(json.loads(builder(self.opening("vcs_read")))["publish_gap"])
            # Without a configured ci_branch the retained branches still project.
            retained = json.loads(builder(self.opening(branch="")))["publish_gap"]
            self.assertEqual(by_branch(retained, "main")["gap"], 0)

    def test_missing_seek_or_snapshot_is_not_absence(self):
        self.dispatch(self.publish("a", 1))
        receipt = self.publish("b", 2)
        path = CiRequests(self.project.root)._seek_path(receipt["publication_id"])
        path.unlink()
        self.assertIsNone(by_branch(publish_gap_fact(self.opening()), "main")["gap"])
        self.assertFalse(path.exists())
        self.cache(failures={"main": [
            {"sha": "b" * 40, "check": "job", "run": "42"}]})
        fact = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual((fact["gap"], fact["observed_checks"], fact["workflows"]),
                         (0, [{"check": "job", "result": "failure", "run_id": "42"}], []))
        self.assertTrue(fact["may_be_incomplete"])
        unbound = self.publish("c", 3, bound=False)
        # Receipt order needs no snapshot binding: the unbound head is one
        # publication since the last tested one.
        self.assertEqual(by_branch(publish_gap_fact(self.opening()), "main")["gap"], 1)
        self.dispatch(unbound)
        self.assertEqual(by_branch(publish_gap_fact(self.opening()), "main")["gap"], 0)

    def test_partial_page_requires_unpublished_intermediates(self):
        outside = self.publish("a", 1)
        ancestor = self.publish("b", 3)
        self.dispatch(ancestor)
        self.publish("c", None)  # Same files as the head, different snapshot.
        head = self.publish("c", 4)
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=2))
        context = self.opening()
        with patch("mizu_development.publication.safe_read", wraps=safe_read) as reads:
            fact = by_branch(publish_gap_fact(context), "main")
        self.assertNotIn(outside["publication_id"] + ".external.json",
                         [call.args[1] for call in reads.call_args_list])
        self.assertEqual(fact["gap"], 1)
        self.assertEqual(fact["ancestor"]["publication_id"], ancestor["publication_id"])
        self.assertEqual([row["publication_id"] for row in fact["pending"]],
                         [head["publication_id"]])

        # The tested receipt is second on the page: receipt order answers it
        # without any ancestry proof.
        latest = self.publish("d", 6)
        self.dispatch(head)
        row = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual(row["gap"], 1)
        self.assertEqual(row["ancestor"]["publication_id"], head["publication_id"])
        self.assertEqual([item["publication_id"] for item in row["pending"]],
                         [latest["publication_id"]])

    def test_two_branches_isolated_pending_then_one_runs(self):
        main_head = self.publish("a", 1, branch="main")
        other_head = self.publish("b", 2, branch="other")
        for builder in (prompt_for, prompt_delta_for):
            fact = json.loads(builder(self.opening()))["publish_gap"]
            self.assertEqual(
                [row["branch"] for row in fact["branches"]], ["main", "other"])
            self.assertEqual(by_branch(fact, "main")["gap"], 1)
            self.assertEqual(by_branch(fact, "other")["gap"], 1)
            self.assertEqual(by_branch(fact, "main")["head"]["publication_id"],
                             main_head["publication_id"])
            self.assertEqual(by_branch(fact, "other")["head"]["publication_id"],
                             other_head["publication_id"])
        self.dispatch(other_head)
        for builder in (prompt_for, prompt_delta_for):
            fact = json.loads(builder(self.opening()))["publish_gap"]
            self.assertEqual(by_branch(fact, "other")["gap"], 0)
            self.assertEqual(by_branch(fact, "other")["pending"], [])
            # Recording on one branch leaves the other pending.
            self.assertEqual(by_branch(fact, "main")["gap"], 1)
            self.assertEqual(
                [row["publication_id"] for row in by_branch(fact, "main")["pending"]],
                [main_head["publication_id"]])
        # The gap survives without a configured ci_branch.
        fact = json.loads(prompt_for(self.opening(branch="")))["publish_gap"]
        self.assertEqual(by_branch(fact, "other")["gap"], 0)
        self.assertEqual(by_branch(fact, "main")["gap"], 1)

    def test_one_inventory_and_shared_validation_budget(self):
        self.publish("a", 1)
        self.dispatch(self.publish("b", 2))
        other = self.publish("c", 3, "other")
        context = self.opening()
        with patch.object(Publication, "_read_inventory", wraps=Publication._read_inventory) as inventory, \
                patch.object(Publication, "_read_key_index", wraps=Publication._read_key_index) as index:
            fact = publish_gap_fact(context)
        index.assert_not_called()
        # Only the branch-heads view; per-branch histories need no key-index read.
        self.assertEqual(inventory.call_count, 1)
        self.assertEqual(by_branch(fact, "other")["gap"], 1)
        self.dispatch(other)
        context = self.opening()
        with patch.object(Publication, "_read_key_index") as index:
            fact = publish_gap_fact(context)
        index.assert_not_called()
        # Branch pages validate only the live rows they actually visit; retired
        # rows use their exact archive and CI-retirement witnesses.
        self.assertFalse(fact["may_be_incomplete"])
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=1))
        fact = publish_gap_fact(self.opening())
        self.assertEqual([row["branch"] for row in fact["branches"]], ["main"])
        self.assertFalse(fact["branches"][0]["may_be_incomplete"])
        self.assertTrue(fact["may_be_incomplete"])

    def test_branch_page_rejects_changed_live_receipt_bytes(self):
        receipt = self.publish("a", 1)
        store = Publication._receipt_store_for_id(self.project.root, receipt["publication_id"])
        path = store.path("external")
        path.write_text("{}", encoding="utf-8")
        pages, incomplete = Publication.branch_pages(self.project.root, self.config.publication_evidence)
        self.assertFalse(incomplete)
        with self.assertRaisesRegex(Denied, "archive witness"):
            next(pages["main"])

    def test_retired_line_serves_exact_ancestry_and_ci_order(self):
        from mizu_development.ci_polling import publication_order
        receipts = []
        parent = None
        stamps = [f"2026-01-01T00:00:0{number}+00:00" for number in range(1, 5)]
        with patch("mizu_development.publication.now", side_effect=stamps):
            for number, letter in enumerate(("a", "b", "c", "d"), 1):
                receipt = Publication.record_external(
                    self.project.root, branch="main", published_sha=letter * 40,
                    code_digest=f"{number + 900:064x}", approval="approval",
                    projection=public_source_identity({}), branch_parent=parent)
                receipts.append(receipt)
                parent = receipt["publication_id"]
                if number == 2:
                    self.dispatch(receipt)
        live = {path.name.split(".")[0] for path in
                (self.project.root / "evidence" / "publications").iterdir()
                if path.name.endswith(".external.json")}
        # The CI dispatch pins the second full receipt, the newest stays live,
        # and the unreferenced first and third are retired with archive witnesses.
        self.assertEqual(live, {receipts[1]["publication_id"],
                                receipts[3]["publication_id"]})
        wanted = {receipts[0]["published_sha"], receipts[2]["published_sha"],
                  receipts[3]["published_sha"]}
        ranks, complete, closed = publication_order(
            self.project, self.config, {"main": wanted}, key="published_sha")
        self.assertIn("main", complete)
        self.assertEqual(ranks["main"], {
            receipts[3]["published_sha"]: 0,
            receipts[2]["published_sha"]: 1,
            receipts[1]["published_sha"]: 2,
            receipts[0]["published_sha"]: 3})
        self.assertIn("main", closed)
        row = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual(row["gap"], 2, row)
        self.assertEqual(row["ancestor"]["publication_id"],
                         receipts[1]["publication_id"])
        self.assertEqual([item["publication_id"] for item in row["pending"]],
                         [receipts[3]["publication_id"], receipts[2]["publication_id"]])

    def test_lost_receipt_and_seek_are_not_a_retirement(self):
        from mizu_development.ci_requests import CiRequests
        first = self.publish("a", 1)
        self.dispatch(first)
        self.publish("b", 2)
        identity = first["publication_id"]
        CiRequests(self.project.root)._seek_path(identity).unlink()
        (self.project.root / "evidence" / "publications" / (identity + ".external.json")).unlink()
        self.publish("c", 3)  # Rebuild the live inventory after loss.
        row = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertTrue(row["may_be_incomplete"])
        self.assertIsNone(row["gap"])
        self.assertEqual(row["reason"], "unreadable_publication_evidence")

    def test_revert_same_files_reports_gap_like_complete(self):
        # Published A -> checked B -> unpublished A' (same files, distinct
        # snapshot) -> published C. Exact snapshot IDs must not confuse A'
        # with the off-page receipt A.
        self.publish("a", 1)
        ancestor = self.publish("b", 2)
        self.dispatch(ancestor)
        self.publish("a", None)  # Unpublished revert of A.
        head = self.publish("c", 3)
        full = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual(full["gap"], 1)
        self.assertEqual(full["ancestor"]["publication_id"], ancestor["publication_id"])
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=2))
        context = self.opening()
        page = by_branch(publish_gap_fact(context), "main")
        self.assertEqual(page["gap"], 1)
        self.assertEqual(page["ancestor"]["publication_id"], ancestor["publication_id"])
        self.assertEqual([row["publication_id"] for row in page["pending"]],
                         [head["publication_id"]])

    def test_unbound_receipt_beyond_display_chunk_keeps_exact_ci_coverage(self):
        ancestor = self.publish("a", 1)
        self.dispatch(ancestor)
        middle = self.publish("b", 2, bound=False)
        head = self.publish("c", 3)
        with patch("mizu_development.publication.LIST_PAGE_LIMIT", 2):
            row = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual(row["gap"], 2)
        self.assertEqual(row["ancestor"]["publication_id"], ancestor["publication_id"])
        self.assertEqual([item["publication_id"] for item in row["pending"]],
                         [head["publication_id"], middle["publication_id"]])

    def test_exact_ci_coverage_traverses_more_than_one_history_page(self):
        receipts = []
        parent = None
        stamps = [f"2026-01-01T00:{number // 60:02d}:{number % 60:02d}+00:00"
                  for number in range(101)]
        with patch("mizu_development.publication.now", side_effect=stamps):
            for number in range(101):
                receipt = Publication.record_external(
                    self.project.root, branch="main", published_sha=f"{number:040x}",
                    code_digest=f"{number + 500:064x}", approval="approval",
                    projection=public_source_identity({}), branch_parent=parent)
                receipts.append(receipt)
                parent = receipt["publication_id"]
                if number == 0:
                    self.dispatch(receipt)
        row = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual(row["gap"], 100)
        self.assertEqual(row["ancestor"]["publication_id"], receipts[0]["publication_id"])
        self.assertEqual(row["pending"][0]["publication_id"], receipts[-1]["publication_id"])

    def test_corrupt_or_missing_branch_heads_fail_closed(self):
        self.publish("a", 1)
        ancestor = self.publish("b", 2)
        self.dispatch(ancestor)
        path = self.project.root / "evidence/publication-keys/branch-heads.json"
        view = json.loads(path.read_bytes())
        self.assertEqual(len(view["entries"]), 1)
        view["entries"].clear()
        write_json(path, view)
        fact = publish_gap_fact(self.opening())
        self.assertTrue(fact["may_be_incomplete"])
        self.assertEqual(fact["branches"], [])
        path.unlink()
        with self.assertRaises(ObsoletePublicationKeyIndex):
            publish_gap_fact(self.opening())

    def test_history_lazy_validates_only_consumed_slice(self):
        receipts = []
        for i in range(26):
            snaps = self.project.snapshots
            (self.project.workspace / "app.py").write_text(f"content-{i}")
            snap = snaps.create(
                snaps.capture_files(self.project.workspace),
                goal="Goal", state="", run="offline", outcome="wait",
                summary=f"content-{i}")
            snaps.publish(snap)
            stamp = f"2026-01-01T00:00:{i:02d}+00:00"
            with patch("mizu_development.publication.now", return_value=stamp):
                receipts.append(Publication.record_external(
                    self.project.root, branch="main",
                    published_sha=f"{i:040x}",
                    code_digest=snap["code_digest"], approval="approval",
                    projection=public_source_identity(snap["files"]),
                    snapshots=snaps, snapshot_id=snap["id"],
                    branch_parent=(receipts[-1]["publication_id"] if receipts else None)))
        ancestor, head = receipts[-2], receipts[-1]
        self.dispatch(ancestor)
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=2))
        with patch.object(Publication, "_validate_entries",
                          wraps=Publication._validate_entries) as validated, \
                patch("mizu_development.publication.safe_read", wraps=safe_read) as reads:
            fact = by_branch(publish_gap_fact(self.opening()), "main")
        total = sum(len(call.args[0]) for call in validated.call_args_list)
        self.assertEqual(fact["gap"], 1)
        self.assertEqual(fact["ancestor"]["publication_id"], ancestor["publication_id"])
        self.assertEqual(
            [row["publication_id"] for row in fact["pending"]],
            [head["publication_id"]])
        self.assertLessEqual(total, 4)
        self.assertNotIn("receipt-key-index.json",
                         [call.args[1] for call in reads.call_args_list])

    def test_branch_history_writes_are_change_proportional(self):
        from mizu_development import publication as pubmod
        main_first = self.publish("a", 1, branch="main")
        other_first = self.publish("b", 2, branch="other")
        other_second = self.publish("c", 3, branch="other")

        def hist_path(branch):
            return (self.project.root / "evidence" / "publication-keys"
                    / "branches" / pubmod._history_file_name(branch))

        def hist_stat(branch):
            return pubmod._index_stat(hist_path(branch))

        main_before = hist_stat("main")
        main_bytes = hist_path("main").read_bytes()
        other_before = hist_stat("other")
        with patch.object(Publication, "_read_branch_history",
                          side_effect=AssertionError("full archive scan during append")):
            main_second = self.publish("d", 4, branch="main")
        # Only the changed branch gains one appended history record; its
        # inode and existing prefix stay intact, and the idle branch keeps
        # its exact stat, so writer I/O stays change-proportional.
        self.assertEqual(hist_stat("other"), other_before)
        self.assertEqual(hist_stat("main")[0], main_before[0])
        self.assertNotEqual(hist_stat("main"), main_before)
        self.assertTrue(hist_path("main").read_bytes().startswith(main_bytes))
        fact = publish_gap_fact(self.opening())
        main_row = by_branch(fact, "main")
        other_row = by_branch(fact, "other")
        self.assertEqual(main_row["head"]["publication_id"],
                         main_second["publication_id"])
        self.assertEqual(other_row["head"]["publication_id"],
                         other_second["publication_id"])
        self.assertEqual(main_row["gap"], 2)
        self.assertEqual(other_row["gap"], 2)
        # Retiring a receipt removes only the live index entry; the idle
        # branch archive keeps its retired summary and is not rewritten.
        other_mid = hist_stat("other")
        with patch("mizu_development.publication_retention.collect",
                   return_value={other_first["publication_id"]}):
            self.publish("e", 5, branch="main")
        self.assertEqual(hist_stat("other"), other_mid)
        index = json.loads((self.project.root / "evidence"
                            / "publication-keys" / "receipt-key-index.json").read_bytes())
        ids = {entry["publication_id"] for entry in index["entries"]}
        self.assertNotIn(other_first["publication_id"], ids)
        self.assertIn(other_second["publication_id"], ids)
        self.assertIn(main_second["publication_id"], ids)
        fact = publish_gap_fact(self.opening())
        other_row = by_branch(fact, "other")
        self.assertEqual(other_row["head"]["publication_id"],
                         other_second["publication_id"])
        self.assertEqual(other_row["gap"], 2)

    def _bulk_branch_with_gap(self, total_receipts, branch="main"):
        """Build many receipts with one unpublished gap near the head.

        Returns ``(receipts, unpublished_snapshot)`` where receipts holds
        ``total_receipts`` bound receipts and the snapshot chain contains one
        unpublished snapshot between the last two receipts. Writer index work
        is deferred to one repair write so setup stays linear.
        """
        from mizu_development import publication as pubmod
        snaps = self.project.snapshots
        (self.project.workspace / "app.py").write_text("bulk-base")
        captured = snaps.capture_files(self.project.workspace)

        def bulk_write(store, record, kind, policy, before_stamp):
            from mizu_development.ci_requests import CiRequests
            ci = CiRequests(store.root.parent.parent)
            ci._establish_empty_locked(record["publication_id"])
            store._write(kind, record)

        receipts = []
        with patch.object(Publication, "_write_with_key_index", side_effect=bulk_write):
            for i in range(total_receipts - 1):
                snap = snaps.create(captured, goal="Goal", state="", run="offline",
                                    outcome="wait", summary=f"bulk-{i}")
                snaps.publish(snap)
                stamp = f"2026-01-01T00:{i // 60:02d}:{i % 60:02d}+00:00"
                with patch("mizu_development.publication.now", return_value=stamp):
                    receipts.append(Publication.record_external(
                        self.project.root, branch=branch, published_sha=f"{i:040x}",
                        code_digest=snap["code_digest"], approval="approval",
                        projection=public_source_identity(snap["files"]),
                        snapshots=snaps, snapshot_id=snap["id"],
                        branch_parent=(receipts[-1]["publication_id"] if receipts else None)))
            unpublished = snaps.create(captured, goal="Goal", state="", run="offline",
                                       outcome="wait", summary="bulk-gap")
            snaps.publish(unpublished)
            head_snap = snaps.create(captured, goal="Goal", state="", run="offline",
                                     outcome="wait", summary="bulk-head")
            snaps.publish(head_snap)
            stamp = f"2026-01-01T00:{(total_receipts - 1) // 60:02d}:{(total_receipts - 1) % 60:02d}+00:00"
            with patch("mizu_development.publication.now", return_value=stamp):
                receipts.append(Publication.record_external(
                    self.project.root, branch=branch,
                    published_sha=f"{total_receipts - 1:040x}",
                    code_digest=head_snap["code_digest"], approval="approval",
                    projection=public_source_identity(head_snap["files"]),
                    snapshots=snaps, snapshot_id=head_snap["id"],
                    branch_parent=receipts[-1]["publication_id"]))
        store = Publication._receipt_store(self.project.root)
        policy = self.config.publication_evidence
        index = Publication._build_key_index(store, policy)
        Publication._write_key_index(store, index, None)
        return receipts, unpublished

    def test_rewritten_branch_does_not_inherit_an_older_run(self):
        old = self.publish("a", 1)
        self.dispatch(old)
        self.publish("b", 2)
        head = self.publish("c", 3, line="start")
        row = by_branch(publish_gap_fact(self.opening()), "main")
        # The rewritten line holds one publication and no run: the tested
        # publication on the old line is not an ancestor and not a distance.
        self.assertEqual(row["gap"], 1)
        self.assertEqual(row["reason"], "no_run_on_line")
        self.assertIsNone(row["ancestor"])
        self.assertEqual([item["publication_id"] for item in row["pending"]],
                         [head["publication_id"]])

    def test_a_parent_missing_from_history_is_a_broken_line_not_a_gap(self):
        from mizu_development import publication as pubmod
        first = self.publish("a", 1)
        second = self.publish("b", 2)
        head = self.publish("c", 3)
        # A bad history rewrite can leave the asserted parent absent even if
        # its full receipt payload still exists.
        (self.project.root / "evidence" / "publications"
         / (first["publication_id"] + ".external.json")).unlink()
        directory = self.project.root / "evidence" / "publication-keys"
        (directory / "branches" / (pubmod._history_file_name("main"))).unlink()
        (directory / "branch-heads.json").unlink()
        store = Publication._receipt_store(self.project.root)
        policy = self.config.publication_evidence
        Publication._write_key_index(store, Publication._build_key_index(store, policy), None)
        row = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual(row["reason"], "line_broken")
        self.assertIsNone(row.get("gap"))
        self.assertIsNone(row.get("ancestor"))
        self.assertEqual([item["publication_id"] for item in row["pending"]],
                         [head["publication_id"], second["publication_id"]])

    def test_unrecorded_line_is_not_continued(self):
        old = self.publish("a", 1)
        self.dispatch(old)
        self.publish("b", 2)
        unrecorded = self.publish("c", 3, line="unrecorded")
        head = self.publish("d", 4)
        row = by_branch(publish_gap_fact(self.opening()), "main")
        # The earlier form asserts nothing: older receipts are unknown, not
        # assumed to be on this line.
        self.assertIsNone(row["gap"])
        self.assertEqual(row["reason"], "unrecorded_line")
        self.assertEqual([item["publication_id"] for item in row["pending"]],
                         [head["publication_id"], unrecorded["publication_id"]])

    def test_line_that_skips_its_predecessor_is_broken(self):
        first = self.publish("a", 1)
        self.publish("b", 2)
        third = self.publish("c", 3, line=first["publication_id"])
        head = self.publish("d", 4)
        row = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertIsNone(row["gap"])
        self.assertEqual(row["reason"], "line_broken")
        self.assertEqual([item["publication_id"] for item in row["pending"]],
                         [head["publication_id"], third["publication_id"]])

    def test_truncated_page_work_follows_the_page_not_the_branch(self):
        # Keep the branch above the 105-record work bound without surplus setup writes.
        receipts, _ = self._bulk_branch_with_gap(130)
        ancestor, head = receipts[-2], receipts[-1]
        self.dispatch(ancestor)
        validated = []
        real_validate = Publication._validate_entries

        def counted_validate(entries):
            validated.append(len(entries))
            return real_validate(entries)

        with patch.object(Publication, "_validate_entries",
                          side_effect=counted_validate, autospec=True):
            fact = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual(fact["gap"], 1)
        self.assertEqual(fact["ancestor"]["publication_id"], ancestor["publication_id"])
        self.assertEqual([row["publication_id"] for row in fact["pending"]],
                         [head["publication_id"]])
        # Work follows the page, never the branch size.
        self.assertLessEqual(sum(validated), 105)
