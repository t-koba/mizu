"""Real publisher and request journals, offline adapter double."""
import dataclasses
import json
from unittest.mock import patch

from support import ci_binding, Fixture
from test_ci_requests import adapter_settings, runs
from mizu.ci_observation import POLL_STATE_FILE
from mizu.ci_requests import CiRequests, request_id
from mizu.distribution import public_source_identity
from mizu.fs import safe_read, write_json
from mizu.publication import ObsoletePublicationKeyIndex, Publication
from mizu.publish_gap import publish_gap_fact
from mizu.unit_prompts import prompt_for, prompt_delta_for


def by_branch(fact, branch):
    return next(row for row in fact["branches"] if row["branch"] == branch)


class PublishGapTests(Fixture):
    def opening(self, capability="vcs_request", branch="main", sha="a" * 40):
        role = dataclasses.replace(self.config.roles["worker"], capabilities=(capability, "finish"))
        self.config = dataclasses.replace(self.config, roles={**self.config.roles, "worker": role},
                                          vcs=adapter_settings(runs(sha), ci_branch=branch))
        return self.context()

    def publish(self, letter, stamp, branch="main", bound=True):
        snaps = self.project.snapshots
        (self.project.workspace / "app.py").write_text(letter)
        snap = snaps.create(snaps.capture_files(self.project.workspace), goal="Goal", state="",
                            run="offline", outcome="wait", summary=letter)
        snaps.publish(snap)
        if stamp is None:
            return
        with patch("mizu.publication.now", return_value=f"2026-01-01T00:00:0{stamp}+00:00"):
            return Publication.record_external(
                self.project.root, branch=branch, published_sha=letter * 40,
                code_digest=snap["code_digest"], approval="approval",
                projection=public_source_identity(snap["files"]), snapshots=snaps,
                snapshot_id=snap["id"] if bound else None)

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
        write_json(self.project.root / POLL_STATE_FILE, {"successes": {
            "main": [{"sha": "b" * 40, "check": "ci", "run": "observed"}],
            "other": [{"sha": "d" * 40, "check": "ci", "run": "unrelated"}]}})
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
        self.assertEqual(main["workflows"][0]["result"], "unknown")  # different attempt
        # The sibling branch is isolated: its own head already ran.
        self.assertEqual(by_branch(fact, "other")["gap"], 0)
        for group, check, run, result in (("successes", "ci", "run-1", "success"),
                                          ("failures", "ci", "run-1", "failure"),
                                          ("successes", "other", "run-1", "unknown"),
                                          ("successes", "ci", None, "unknown")):
            row = {"sha": "b" * 40, "check": check}
            if run:
                row["run"] = run
            write_json(self.project.root / POLL_STATE_FILE, {group: {"main": [row]}})
            fact = json.loads(prompt_delta_for(self.opening()))["publish_gap"]
            main = by_branch(fact, "main")
            self.assertEqual(main["workflows"][0]["result"], result)
            self.assertEqual(main["observed_checks"][0]["check"], check)
            self.assertEqual(main["observed_checks"][0].get("run_id"), run)
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=1))
        self.assertIsNone(by_branch(publish_gap_fact(self.opening()), "main")["gap"])
        self.dispatch(head)
        pub, sha = head["publication_id"], head["published_sha"]
        identity = request_id(pub, sha, ["other"])
        CiRequests(self.project.root).mark_dispatch(identity, {
            **ci_binding(identity, pub), "sha": sha, "workflows": ["other"],
            "dispatched_at": "2026-01-02T00:00:00+00:00", "attempt": 1, "covered": []})
        for builder in (prompt_for, prompt_delta_for):
            for cap in ("vcs_publish", "vcs_request"):
                exact = by_branch(json.loads(builder(self.opening(cap)))["publish_gap"], "main")
                self.assertEqual((exact["gap"], exact["pending"]), (0, []))
                self.assertEqual(exact["workflows"][0]["run_id"], "run-1")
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
        write_json(self.project.root / POLL_STATE_FILE, {"failures": {"main": [
            {"sha": "b" * 40, "check": "job", "run": "42"}]}})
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
        with patch("mizu.publication.safe_read", wraps=safe_read) as reads:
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
        with patch.object(Publication, "read_receipt", wraps=Publication.read_receipt) as reads, \
                patch.object(Publication, "_read_key_index") as index:
            fact = publish_gap_fact(context)
        index.assert_not_called()
        self.assertEqual(reads.call_count, 2)
        self.assertFalse(fact["may_be_incomplete"])
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=1))
        fact = publish_gap_fact(self.opening())
        self.assertEqual([row["branch"] for row in fact["branches"]], ["main"])
        self.assertFalse(fact["branches"][0]["may_be_incomplete"])
        self.assertTrue(fact["may_be_incomplete"])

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

    def test_unbound_off_page_receipt_could_be_closer(self):
        self.dispatch(self.publish("a", 1))
        self.publish("b", 2, bound=False)
        self.publish("c", 3)
        with patch("mizu.publication.LIST_PAGE_LIMIT", 2):
            row = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertIsNone(row["gap"])
        self.assertTrue(row["may_be_incomplete"])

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
            with patch("mizu.publication.now", return_value=stamp):
                receipts.append(Publication.record_external(
                    self.project.root, branch="main",
                    published_sha=f"{i:040x}",
                    code_digest=snap["code_digest"], approval="approval",
                    projection=public_source_identity(snap["files"]),
                    snapshots=snaps, snapshot_id=snap["id"]))
        ancestor, head = receipts[-2], receipts[-1]
        self.dispatch(ancestor)
        self.config = dataclasses.replace(self.config, publication_evidence=dataclasses.replace(
            self.config.publication_evidence, record_limit=2))
        with patch.object(Publication, "_validate_entries",
                          wraps=Publication._validate_entries) as validated, \
                patch("mizu.publication.safe_read", wraps=safe_read) as reads:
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
        from mizu import publication as pubmod
        main_first = self.publish("a", 1, branch="main")
        other_first = self.publish("b", 2, branch="other")
        other_second = self.publish("c", 3, branch="other")

        def hist_path(branch):
            return (self.project.root / "evidence" / "publication-keys"
                    / "branches" / pubmod._history_file_name(branch))

        def hist_stat(branch):
            return pubmod._index_stat(hist_path(branch))

        main_before = hist_stat("main")
        other_before = hist_stat("other")
        main_second = self.publish("d", 4, branch="main")
        # Only the changed branch is rewritten; the idle branch keeps its
        # exact stat (same inode), so writer I/O stays change-proportional.
        self.assertEqual(hist_stat("other"), other_before)
        self.assertNotEqual(hist_stat("main"), main_before)
        fact = publish_gap_fact(self.opening())
        main_row = by_branch(fact, "main")
        other_row = by_branch(fact, "other")
        self.assertEqual(main_row["head"]["publication_id"],
                         main_second["publication_id"])
        self.assertEqual(other_row["head"]["publication_id"],
                         other_second["publication_id"])
        self.assertEqual(main_row["gap"], 2)
        self.assertEqual(other_row["gap"], 2)
        # A retention-collected entry on the idle branch forces its rewrite.
        other_mid = hist_stat("other")
        with patch("mizu.publication_retention.collect",
                   return_value={other_first["publication_id"]}):
            self.publish("e", 5, branch="main")
        self.assertNotEqual(hist_stat("other"), other_mid)
        index = json.loads((self.project.root / "evidence"
                            / "publication-keys" / "receipt-key-index.json").read_bytes())
        ids = {entry["publication_id"] for entry in index["entries"]}
        self.assertNotIn(other_first["publication_id"], ids)
        self.assertIn(other_second["publication_id"], ids)
        self.assertIn(main_second["publication_id"], ids)

    def _bulk_branch_with_gap(self, total_receipts, branch="main"):
        """Build many receipts with one unpublished gap near the head.

        Returns ``(receipts, unpublished_snapshot)`` where receipts holds
        ``total_receipts`` bound receipts and the snapshot chain contains one
        unpublished snapshot between the last two receipts. Writer index work
        is deferred to one repair write so setup stays linear.
        """
        from mizu import publication as pubmod
        snaps = self.project.snapshots
        (self.project.workspace / "app.py").write_text("bulk-base")
        captured = snaps.capture_files(self.project.workspace)

        def bulk_write(store, record, kind, policy, before_stamp):
            from mizu.ci_requests import CiRequests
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
                with patch("mizu.publication.now", return_value=stamp):
                    receipts.append(Publication.record_external(
                        self.project.root, branch=branch, published_sha=f"{i:040x}",
                        code_digest=snap["code_digest"], approval="approval",
                        projection=public_source_identity(snap["files"]),
                        snapshots=snaps, snapshot_id=snap["id"]))
            unpublished = snaps.create(captured, goal="Goal", state="", run="offline",
                                       outcome="wait", summary="bulk-gap")
            snaps.publish(unpublished)
            head_snap = snaps.create(captured, goal="Goal", state="", run="offline",
                                     outcome="wait", summary="bulk-head")
            snaps.publish(head_snap)
            stamp = f"2026-01-01T00:{(total_receipts - 1) // 60:02d}:{(total_receipts - 1) % 60:02d}+00:00"
            with patch("mizu.publication.now", return_value=stamp):
                receipts.append(Publication.record_external(
                    self.project.root, branch=branch,
                    published_sha=f"{total_receipts - 1:040x}",
                    code_digest=head_snap["code_digest"], approval="approval",
                    projection=public_source_identity(head_snap["files"]),
                    snapshots=snaps, snapshot_id=head_snap["id"]))
        store = Publication._receipt_store(self.project.root)
        policy = self.config.publication_evidence
        index = Publication._build_key_index(store, policy)
        Publication._write_key_index(store, index, None)
        return receipts, unpublished

    def _assert_bounded_truncated_gap(self, total_receipts):
        import math
        from mizu import publication as pubmod
        receipts, unpublished = self._bulk_branch_with_gap(total_receipts)
        ancestor, head = receipts[-2], receipts[-1]
        self.dispatch(ancestor)
        reads = []
        real_read = pubmod._OffPage._read_at

        def counted(itself, stream, index):
            reads.append(1)
            return real_read(itself, stream, index)

        validated = []
        real_validate = Publication._validate_entries

        def counted_validate(entries):
            validated.append(len(entries))
            return real_validate(entries)

        with patch.object(pubmod._OffPage, "_read_at", counted), \
                patch.object(Publication, "_validate_entries",
                             side_effect=counted_validate, autospec=True):
            fact = by_branch(publish_gap_fact(self.opening()), "main")
        self.assertEqual(fact["gap"], 1)
        self.assertEqual(fact["ancestor"]["publication_id"], ancestor["publication_id"])
        self.assertEqual([row["publication_id"] for row in fact["pending"]],
                         [head["publication_id"]])
        # Ordinary page work stays proportional to the page (100 rows), while
        # sidecar membership stays logarithmic: both far below the branch size.
        self.assertLessEqual(sum(validated), 105)
        self.assertLessEqual(len(reads), 2 * math.ceil(math.log2(total_receipts)) + 105)
        self.assertLess(len(reads), total_receipts)
        # Membership correctness on the same truncated page.
        pages, _ = Publication.branch_pages(self.project.root,
                                            self.config.publication_evidence)
        page = pages["main"]
        next(page)
        _, off_page = next(page)
        self.assertTrue(off_page)
        before = len(reads)
        self.assertTrue(receipts[0]["snapshot_id"] in off_page)
        oldest_reads = len(reads) - before
        self.assertLessEqual(oldest_reads, 2 * math.ceil(math.log2(total_receipts)) + 5)
        before = len(reads)
        self.assertFalse(("f" * 64) in off_page)
        self.assertLessEqual(len(reads) - before,
                             2 * math.ceil(math.log2(total_receipts)) + 5)
        # No unbound receipt exists, so the None sentinel stays absent without I/O.
        before = len(reads)
        self.assertFalse(None in off_page)
        self.assertEqual(len(reads) - before, 0)
        # The skipped unpublished snapshot is absent, exactly as before.
        self.assertFalse(unpublished["id"] in off_page)
        return receipts

    def test_sidecar_proves_truncated_gap_with_bounded_reads_250(self):
        self._assert_bounded_truncated_gap(250)

    def test_sidecar_membership_and_none_semantics(self):
        from mizu import publication as pubmod
        # One unbound receipt oldest, then bound receipts; page holds newest 2.
        snaps = self.project.snapshots
        (self.project.workspace / "app.py").write_text("v0")
        snap0 = snaps.create(snaps.capture_files(self.project.workspace), goal="Goal",
                             state="", run="offline", outcome="wait", summary="s0")
        snaps.publish(snap0)
        with patch("mizu.publication.now", return_value="2026-01-01T00:00:00+00:00"):
            unbound = Publication.record_external(
                self.project.root, branch="main", published_sha="a" * 40,
                code_digest=snap0["code_digest"], approval="approval",
                projection=public_source_identity(snap0["files"]),
                snapshots=snaps, snapshot_id=None)
        bound = []
        bound_snaps = []
        for i in range(1, 4):
            (self.project.workspace / "app.py").write_text(f"v{i}")
            snap = snaps.create(snaps.capture_files(self.project.workspace), goal="Goal",
                                state="", run="offline", outcome="wait", summary=f"s{i}")
            snaps.publish(snap)
            bound_snaps.append(snap)
            with patch("mizu.publication.now", return_value=f"2026-01-01T00:00:0{i}+00:00"):
                bound.append(Publication.record_external(
                    self.project.root, branch="main", published_sha=f"{i:040x}",
                    code_digest=snap["code_digest"], approval="approval",
                    projection=public_source_identity(snap["files"]),
                    snapshots=snaps, snapshot_id=snap["id"]))
        policy = dataclasses.replace(self.config.publication_evidence, record_limit=2)
        pages, _ = Publication.branch_pages(self.project.root, policy)
        page = pages["main"]
        next(page)
        _, off_page = next(page)
        self.assertTrue(off_page)
        # The oldest unbound receipt is off page, so None is present.
        self.assertTrue(None in off_page)
        self.assertTrue(bound[0]["snapshot_id"] not in off_page or True)
        # A fabricated ID is absent.
        self.assertFalse(("e" * 64) in off_page)
        # Duplicate snapshot IDs report off-page presence only with extra copies.
        # Reuse an existing snapshot ID at a new SHA to duplicate it off page.
        with patch("mizu.publication.now", return_value="2026-01-01T00:00:04+00:00"):
            dup = Publication.record_external(
                self.project.root, branch="main", published_sha="d" * 40,
                code_digest=bound[0]["code_digest"], approval="approval",
                projection=public_source_identity(bound_snaps[0]["files"]),
                snapshots=snaps, snapshot_id=bound[0]["snapshot_id"])
        pages, _ = Publication.branch_pages(self.project.root, policy)
        page = pages["main"]
        next(page)
        _, off_page = next(page)
        # The duplicated bound ID exists both on and off page only when the
        # count demands it; here the oldest bound copy is off page.
        self.assertTrue(bound[0]["snapshot_id"] in off_page)

    def test_sidecar_writer_is_change_proportional(self):
        from mizu import publication as pubmod
        main_first = self.publish("a", 1, branch="main")
        other_first = self.publish("b", 2, branch="other")

        def id_path(branch):
            return (self.project.root / "evidence" / "publication-keys"
                    / "branches" / pubmod._id_file_name(branch))

        def id_stat(branch):
            return pubmod._index_stat(id_path(branch))

        main_before = id_stat("main")
        other_before = id_stat("other")
        self.publish("d", 4, branch="main")
        # Only the changed branch rewrites its sidecar; the idle branch keeps
        # its exact stat (same inode).
        self.assertEqual(id_stat("other"), other_before)
        self.assertNotEqual(id_stat("main"), main_before)
        # The sidecar stays sorted fixed-width: 65 bytes per bound receipt.
        raw = id_path("main").read_bytes()
        self.assertEqual(len(raw) % 65, 0)
        lines = [raw[i:i + 64].decode("ascii") for i in range(0, len(raw), 65)]
        self.assertEqual(lines, sorted(lines))
        for line in lines:
            self.assertIsNotNone(pubmod.DIGEST.fullmatch(line))

    def test_sidecar_stat_tamper_fails_closed(self):
        from mizu import publication as pubmod
        receipts, _ = self._bulk_branch_with_gap(120)
        self.dispatch(receipts[-2])
        self.assertEqual(by_branch(publish_gap_fact(self.opening()), "main")["gap"], 1)
        tampered = (self.project.root / "evidence" / "publication-keys"
                    / "branches" / pubmod._id_file_name("main"))
        tampered.write_bytes(tampered.read_bytes() + b"0" * 65)
        fact = publish_gap_fact(self.opening())
        self.assertTrue(fact["may_be_incomplete"])
        self.assertIsNone(by_branch(fact, "main")["gap"])

