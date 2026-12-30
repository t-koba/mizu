"""Keyed publication-receipt lookup: writer-indexed and fail-closed.

Offline only: no adapter, no network, no real publication.
"""
import json
from unittest.mock import patch

from support import Fixture
from mizu_development import publication
from mizu_development import ci_waits
from mizu_development.driver_config import EvidenceBounds
from mizu.distribution import public_source_identity
from mizu.errors import Denied
from mizu.fs import canonical, digest
from mizu_development.publication import Publication

SHA = "a" * 40
OTHER_SHA = "b" * 40
DIGEST = "c" * 64
OTHER_DIGEST = "d" * 64
BRANCH = "published"
APPROVAL = "operator-approval-1"


class ReceiptKeyLookupTests(Fixture):
    def setUp(self):
        super().setUp()
        self.root = self.project.root
        self.directory = self.root / "evidence" / "publications"
        self.policy = EvidenceBounds()
        # This class tests keyed lookup on a stable inventory; retirement has
        # its own suite and would collect older same-branch receipts here.
        collector = patch("mizu_development.publication_retention.collect", return_value=None)
        collector.start()
        self.addCleanup(collector.stop)

    def record(self, **overrides):
        arguments = {"branch": BRANCH, "published_sha": SHA, "code_digest": DIGEST,
                     "approval": APPROVAL, "projection": public_source_identity({})}
        arguments.update(overrides)
        return Publication.record_external(self.root, **arguments)

    def lookup(self, *, branch=BRANCH, code_digest=DIGEST, policy=None):
        return Publication.receipt_for_key(
            self.root, branch, code_digest,
            policy=self.policy if policy is None else policy)

    @property
    def index_path(self):
        return (self.root / "evidence" / publication.KEY_INDEX_DIR
                / publication.KEY_INDEX_FILE)

    def index(self):
        return json.loads(self.index_path.read_text(encoding="utf-8"))

    def test_warm_hit_and_miss_do_not_enumerate_receipt_names(self):
        receipt = self.record()
        self.record(code_digest=OTHER_DIGEST)
        self.assertEqual(self.lookup(), receipt["publication_id"])
        with patch.object(Publication, "_receipt_names",
                          side_effect=AssertionError("directory enumerated")) as names, \
                patch.object(Publication, "_scan_receipts",
                             side_effect=AssertionError("strict rescan")) as scans, \
                patch.object(Publication, "_build_key_index",
                             side_effect=AssertionError("index rebuilt")) as builds:
            self.assertEqual(self.lookup(), receipt["publication_id"])
            self.assertIsNone(self.lookup(code_digest="e" * 64))
        self.assertEqual(names.call_count, 0)
        self.assertEqual(scans.call_count, 0)
        self.assertEqual(builds.call_count, 0)

    def test_zero_matches_and_unrelated_keys_resolve_nothing(self):
        self.assertIsNone(self.lookup())
        other_digest = self.record(code_digest=OTHER_DIGEST)
        other_branch = self.record(branch="other")
        self.assertIsNone(self.lookup())
        self.assertEqual(self.lookup(code_digest=OTHER_DIGEST),
                         other_digest["publication_id"])
        self.assertIsNone(self.lookup(branch="other", code_digest=OTHER_DIGEST))
        self.assertIsNone(self.lookup(branch="unpublished", code_digest=OTHER_DIGEST))
        self.assertEqual(self.lookup(branch="other"), other_branch["publication_id"])

    def test_two_matching_receipts_are_ambiguous(self):
        first = self.record()
        second = self.record(published_sha=OTHER_SHA)
        self.assertNotEqual(first["publication_id"], second["publication_id"])
        page = Publication.list_receipts(self.root, code_digest=DIGEST, branch=BRANCH)
        self.assertEqual(page["total"], 2)
        self.assertIsNone(self.lookup())

    def counted_rebuilds(self):
        """Count bounded rebuilds while leaving their result unchanged."""
        rebuilds = []
        real_build = Publication._build_key_index

        def counted(store, policy):
            rebuilds.append(1)
            return real_build(store, policy)

        return patch.object(Publication, "_build_key_index",
                            side_effect=counted), rebuilds

    def test_only_current_receipt_trees_can_be_read_or_written(self):
        self.record()
        old = self.index()
        old["schema"] = 3
        for entry in old["entries"]:
            self.assertIsNone(entry.pop("snapshot_id"))
        operations = (self.lookup, lambda: Publication.list_receipts(self.root),
                      lambda: Publication.list_receipts(self.root, strict=True),
                      self.record, lambda: self.record(code_digest=OTHER_DIGEST))

        for value, schema in [(old, 3), *(
                ({"schema": schema}, schema) for schema in (2, 4, 5, 7))]:
            self.index_path.write_bytes(canonical(value))
            with self.subTest(index=value), patch("mizu_development.publication_retention.collect",
                    side_effect=AssertionError("collection started")):
                for operation in operations:
                    with self.assertRaisesRegex(
                            publication.ObsoletePublicationKeyIndex,
                            f"schema {schema}; expected {publication.KEY_INDEX_SCHEMA}"):
                        operation()
                self.assertEqual(self.index(), value)

        for value in ({"schema": 5.0}, {}):
            self.index_path.write_bytes(canonical(value))
            with self.subTest(index=value), patch("mizu_development.publication_retention.collect",
                    side_effect=AssertionError("collection started")):
                for operation in operations:
                    with self.assertRaisesRegex(Denied, "Invalid publication key index"):
                        operation()
                self.assertEqual(self.index(), value)

        self.index_path.unlink()
        with patch("mizu_development.publication_retention.collect",
                   side_effect=AssertionError("collection started")):
            for operation in operations:
                with self.assertRaisesRegex(
                        publication.ObsoletePublicationKeyIndex,
                        "Missing publication key index: receipt-key-index.json"):
                    operation()
        self.assertFalse(self.index_path.exists())

    def test_interrupted_first_append_has_a_current_inventory_and_pending_proof(self):
        write = Publication._write_key_index

        def interrupt(store, index, changed_branches=None, *, refresh=False,
                      history_transition=None):
            if index["entries"]:
                raise OSError("index commit interrupted")
            write(store, index, changed_branches, refresh=refresh,
                  history_transition=history_transition)

        with patch.object(Publication, "_write_key_index", side_effect=interrupt):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.record()
        pending = self.index_path.parent / "create-pending.json"
        first = json.loads(pending.read_bytes())
        self.assertEqual(self.index()["entries"], [])
        self.assertEqual(Publication.list_receipts(self.root)["total"], 1)
        with self.assertRaises(Denied):
            self.lookup()
        self.record(code_digest=OTHER_DIGEST)
        self.assertFalse(pending.exists())
        self.assertEqual(self.lookup(), first["publication_id"])

    def test_sequential_writer_calls_need_no_rebuild(self):
        # Product intent and dispatch files precede the first build; the
        # later receipt they authorize is the writer's own file.
        product = Publication(self.root, "e" * 40, "f" * 64, BRANCH, "push",
                              projection=public_source_identity({}))
        intent, _ = product.prepare("approval", "run")
        product.mark_dispatch()
        builds, rebuilds = self.counted_rebuilds()
        with builds:
            first = self.record()
            second = self.record(code_digest=OTHER_DIGEST)
            replay = self.record()  # An identical replay writes no receipt.
            product.complete(intent, "1" * 40)
        self.assertEqual(len(rebuilds), 0)
        self.assertEqual(replay, first)
        self.assertEqual(len(self.index()["entries"]), 3)
        # The appended index carries a current stamp, so warmed lookups work.
        self.assertEqual(self.lookup(), first["publication_id"])
        self.assertEqual(self.lookup(code_digest=OTHER_DIGEST), second["publication_id"])

    def test_copied_in_receipt_forces_a_rebuild_and_denies_until_clean_rebuild(self):
        receipt = self.record()
        copied = self.directory / ("0" * 64 + ".external.json")
        copied.write_bytes(canonical(receipt))
        # Neutralize the stamp change so only the name-set check can detect the
        # out-of-band file: refreshing the old stamp must never index it.
        value = self.index()
        value["stamp"] = publication._directory_stamp(self.directory)
        self.index_path.write_bytes(canonical(value))
        builds, rebuilds = self.counted_rebuilds()
        with builds:
            self.record()  # Replay of the writer's own receipt.
            self.assertEqual(len(rebuilds), 1)
            self.assertTrue(self.index()["incomplete"])
            with self.assertRaises(Denied):
                self.lookup()
            copied.unlink()
            self.record()
            self.assertEqual(len(rebuilds), 2)
        self.assertFalse(self.index()["incomplete"])
        self.assertEqual(self.lookup(), receipt["publication_id"])

    def test_same_name_edit_stays_denied_through_an_append(self):
        matching = self.record()
        edited = self.record(code_digest=OTHER_DIGEST)
        path = self.directory / (edited["publication_id"] + ".external.json")
        original = canonical(edited)
        path.write_bytes(canonical({"approval": "out-of-band"}))
        with self.assertRaises(Denied):
            self.lookup(code_digest=OTHER_DIGEST)
        # A content-only edit leaves the directory stamp and name set intact;
        # appending another receipt must not adopt the changed content.
        builds, rebuilds = self.counted_rebuilds()
        with builds:
            self.record(code_digest="e" * 64)
            self.assertEqual(rebuilds, [])
        with self.assertRaises(Denied):
            self.lookup(code_digest=OTHER_DIGEST)
        entry = next(row for row in self.index()["entries"]
                     if row["publication_id"] == edited["publication_id"])
        self.assertEqual(entry["sha256"], digest(original))
        # Only a fresh writer rebuild clears the denial.
        path.write_bytes(original)
        self.index_path.write_bytes(canonical({"schema": 6}))
        builds, rebuilds = self.counted_rebuilds()
        with builds:
            self.record(code_digest="f" * 64)
            self.assertEqual(len(rebuilds), 1)
        self.assertFalse(self.index()["incomplete"])
        self.assertEqual(self.lookup(), matching["publication_id"])
        self.assertEqual(self.lookup(code_digest=OTHER_DIGEST), edited["publication_id"])

    def test_corrupt_file_blocks_lookup_but_a_writer_still_indexes_its_receipt(self):
        receipt = self.record()
        corrupt = self.directory / ("0" * 64 + ".external.json")
        corrupt.write_text("{}", encoding="utf-8")
        with self.assertRaises(Denied):
            self.lookup()
        # An unrelated corrupt file cannot block a new valid receipt: the
        # writer rebuilds, indexes it and records incompleteness instead.
        newer = self.record(code_digest=OTHER_DIGEST)
        index = self.index()
        self.assertTrue(index["incomplete"])
        self.assertIn(newer["publication_id"],
                      {row["publication_id"] for row in index["entries"]})
        with self.assertRaises(Denied):
            self.lookup()
        with self.assertRaises(Denied):
            self.lookup(code_digest=OTHER_DIGEST)
        corrupt.unlink()
        # Removing the file alone leaves a stale stamp; no reader repairs it.
        with self.assertRaises(Denied):
            self.lookup()
        self.record()
        self.assertFalse(self.index()["incomplete"])
        self.assertEqual(self.lookup(), receipt["publication_id"])
        self.assertEqual(self.lookup(code_digest=OTHER_DIGEST),
                         newer["publication_id"])

    def test_oversized_candidate_is_tolerated_by_writer_and_denies_lookup(self):
        receipt = self.record()
        corrupt = self.directory / ("0" * 64 + ".external.json")
        corrupt.write_bytes(b'{"x":' + b" " * 9000 + b"}")
        with self.assertRaises(Denied):
            self.lookup()
        self.record()
        self.assertTrue(self.index()["incomplete"])
        with self.assertRaises(Denied):
            self.lookup()
        corrupt.unlink()
        self.record()
        self.assertEqual(self.lookup(), receipt["publication_id"])

    def test_incomplete_flag_is_validated_and_denies_lookup(self):
        receipt = self.record()
        value = self.index()
        for invalid in (None, "yes", 1):
            with self.subTest(invalid=invalid):
                mutable = dict(value)
                if invalid is None:
                    del mutable["incomplete"]
                else:
                    mutable["incomplete"] = invalid
                self.index_path.write_bytes(canonical(mutable))
                with self.assertRaises(Denied):
                    self.lookup()
        value["incomplete"] = True
        self.index_path.write_bytes(canonical(value))
        with self.assertRaises(Denied):
            self.lookup()
        # Only a writer rebuild, never a plain append, clears the denial.
        self.record()
        self.assertFalse(self.index()["incomplete"])
        self.assertEqual(self.lookup(), receipt["publication_id"])

    def test_malformed_receipt_name_refuses_rebuild(self):
        self.record()
        malformed = self.directory / ("e" * 64 + ".external.json.bak")
        malformed.write_bytes(canonical({}))
        with self.assertRaises(Denied):
            self.record()

    def test_non_dict_key_index_entry_is_denied(self):
        self.record()
        index = self.root / "evidence" / publication.KEY_INDEX_DIR / publication.KEY_INDEX_FILE
        value = json.loads(index.read_text(encoding="utf-8"))
        value["keys"] = [123]
        index.write_bytes(canonical(value))
        with self.assertRaises(Denied):
            self.lookup()

    def test_key_bounds_and_name_changes_fail_closed(self):
        matching = self.record()
        self.record(code_digest=OTHER_DIGEST)
        # A narrow record budget bounds discovery scans, not keyed index reads.
        self.assertEqual(self.lookup(policy=EvidenceBounds(record_limit=1)),
                         matching["publication_id"])
        relaxed = EvidenceBounds(name_processing_limit=100, record_limit=100)
        self.assertEqual(self.lookup(policy=relaxed), matching["publication_id"])
        outsider = self.directory / ("0" * 64 + ".external.json")
        outsider.write_bytes(canonical({}))
        with self.assertRaises(Denied):
            self.lookup(policy=relaxed)
        # The writer update must rebuild from directory state: refreshing the
        # stamp on the old view would silently clear this denial.
        self.record()
        self.assertTrue(self.index()["incomplete"])
        with self.assertRaises(Denied):
            self.lookup(policy=relaxed)

    def test_resolved_wait_revalidates_digest_and_branch(self):
        snapshot = self.project.snapshots.get()
        receipt = Publication.record_external(
            self.root, branch=BRANCH, published_sha=SHA,
            code_digest=snapshot["code_digest"], approval=APPROVAL,
            projection=public_source_identity(snapshot["files"]))
        wait = {"kind": "publication_ci", "snapshot_id": snapshot["id"],
                "code_digest": snapshot["code_digest"], "branch": BRANCH,
                "checks": ["unit"]}
        store = self.project.work_items
        resolved = ci_waits._resolved(store, wait)
        self.assertEqual(resolved["publication_id"], receipt["publication_id"])
        self.assertEqual(resolved["sha"], SHA)
        self.assertEqual(resolved["snapshot_relation"], "exact")
        # A foreign ID returned by the lookup cannot resolve the wait: the
        # existing per-call digest and branch checks still apply.
        foreign = self.record(code_digest=OTHER_DIGEST)
        with patch.object(Publication, "receipt_for_key", return_value=foreign["publication_id"]):
            self.assertIsNone(ci_waits._resolved(store, wait))

    def observation(self, policy=None):
        return Publication.key_observation(
            self.root, policy=self.policy if policy is None else policy)

    def test_batch_answers_distinct_keys_from_one_index_stamp_and_byte_scan(self):
        first = self.record()
        second = self.record(code_digest=OTHER_DIGEST)
        with patch.object(Publication, "_read_key_index",
                          wraps=Publication._read_key_index) as index_reads, \
                patch.object(publication, "_directory_stamp",
                             wraps=publication._directory_stamp) as stamps, \
                patch.object(publication, "safe_read",
                             wraps=publication.safe_read) as byte_reads, \
                patch.object(Publication, "_validated_receipt",
                             wraps=Publication._validated_receipt) as validations:
            observation = self.observation()
            self.assertEqual(observation.resolve(BRANCH, DIGEST), first["publication_id"])
            self.assertEqual(observation.resolve(BRANCH, OTHER_DIGEST), second["publication_id"])
            observation.receipt(first["publication_id"]).clear()
            self.assertEqual(observation.receipt(first["publication_id"]), first)
            self.assertIsNone(observation.resolve(BRANCH, "e" * 64))
            self.assertIsNone(observation.resolve("unpublished", DIGEST))
        self.assertEqual(index_reads.call_count, 1)
        self.assertEqual(stamps.call_count, 1)
        self.assertEqual(byte_reads.call_count, 3)  # the index and two receipts
        self.assertEqual(validations.call_count, 2)

    def test_single_key_entry_point_reuses_one_observation(self):
        first = self.record()
        second = self.record(code_digest=OTHER_DIGEST, published_sha=OTHER_SHA)
        observation = self.observation()
        with patch.object(Publication, "_read_key_index",
                          wraps=Publication._read_key_index) as index_reads:
            for code_digest, expected in ((DIGEST, first), (OTHER_DIGEST, second),
                                          ("e" * 64, None)):
                self.assertEqual(
                    Publication.receipt_for_key(
                        self.root, BRANCH, code_digest, policy=self.policy,
                        observation=observation),
                    expected["publication_id"] if expected else None)
        self.assertEqual(index_reads.call_count, 1)

    def test_observation_is_bound_to_its_project_root_and_policy(self):
        self.record()
        observation = self.observation()
        with self.assertRaises(Denied):
            Publication.receipt_for_key(self.root, BRANCH, DIGEST,
                                        policy=self.policy, observation=object())
        with self.assertRaises(Denied):
            Publication.receipt_for_key(self.root / "other", BRANCH, DIGEST,
                                        policy=self.policy, observation=observation)
        with self.assertRaises(Denied):
            Publication.receipt_for_key(self.root, BRANCH, DIGEST,
                                        policy=EvidenceBounds(record_limit=1),
                                        observation=observation)

    def test_same_name_change_is_scoped_to_each_fresh_key_observation(self):
        matching = self.record()
        unrelated = self.record(code_digest=OTHER_DIGEST)
        observation = self.observation()
        self.assertEqual(observation.resolve(BRANCH, DIGEST), matching["publication_id"])
        self.assertEqual(observation.resolve(BRANCH, OTHER_DIGEST), unrelated["publication_id"])
        path = self.directory / (unrelated["publication_id"] + ".external.json")
        path.write_bytes(b"{}")

        # A selected receipt is checked against its index witness. An unrelated
        # receipt edit cannot poison that key or an absent-key result, while
        # resolving the changed receipt itself still fails closed.
        fresh = self.observation()
        self.assertEqual(fresh.resolve(BRANCH, DIGEST), matching["publication_id"])
        self.assertIsNone(fresh.resolve(BRANCH, "e" * 64))
        with self.assertRaises(Denied):
            fresh.resolve(BRANCH, OTHER_DIGEST)
        with self.assertRaises(Denied):
            Publication.list_receipts(self.root, strict=True)

        # The earlier observation remains bound to the exact bytes it already
        # verified; no later read silently adopts the changed file.
        self.assertEqual(observation.resolve(BRANCH, OTHER_DIGEST),
                         unrelated["publication_id"])

    def test_fresh_observation_sees_a_rebuilt_index(self):
        matching = self.record()
        old = self.record(code_digest=OTHER_DIGEST)
        observation = self.observation()
        self.assertEqual(observation.resolve(BRANCH, OTHER_DIGEST), old["publication_id"])
        (self.directory / (old["publication_id"] + ".external.json")).unlink()
        replacement = self.record(code_digest="e" * 64)
        fresh = self.observation()
        self.assertIsNone(fresh.resolve(BRANCH, OTHER_DIGEST))
        self.assertEqual(fresh.resolve(BRANCH, DIGEST), matching["publication_id"])
        self.assertEqual(fresh.resolve(BRANCH, "e" * 64), replacement["publication_id"])
        self.assertEqual(observation.resolve(BRANCH, OTHER_DIGEST), old["publication_id"])

    def test_batch_validates_the_candidate_with_index_witnessed_bytes(self):
        receipt = self.record()
        observation = self.observation()
        with patch.object(Publication, "_validated_receipt",
                          side_effect=Denied("candidate refused")) as validate:
            with self.assertRaises(Denied):
                observation.resolve(BRANCH, DIGEST)
        self.assertEqual(validate.call_count, 1)
        with patch.object(Publication, "_validated_receipt",
                          wraps=Publication._validated_receipt) as validate:
            self.assertEqual(observation.resolve(BRANCH, DIGEST), receipt["publication_id"])
        raw, sha = validate.call_args.kwargs["observed"]["external"]
        self.assertEqual(raw, canonical(receipt))
        self.assertEqual(sha, digest(canonical(receipt)))
