"""Immutable lifting facts prove ancestry beyond the rolling history index."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mizu.errors import Denied
from mizu.fs import canonical, digest, write_json
from mizu.snapshot import SnapshotNotDescendant, Snapshots


class SnapshotAncestryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.snapshots = self.open_store()
        workspace = self.root / "workspace"
        workspace.mkdir()
        self.captured = self.snapshots.capture_files(workspace)

    def open_store(self, history_index=8, *, root=None):
        return Snapshots(root or self.root / "store", excludes=(), max_file=64, max_bytes=4096,
                         max_files=4, history_index=history_index)

    def chain(self, length, *, parent=None, branch="main", publish=True):
        records = []
        for i in range(length):
            record = self.snapshots.create(self.captured, parent=parent, goal="ancestry", state="",
                                           run=None, outcome="wait", summary=f"{branch}-{i}")
            if publish:
                self.snapshots.publish(record)
            records.append(record)
            parent = record["id"]
        return records

    def path(self, record):
        return self.snapshots.root / "snapshots" / f"{record['id']}.json"

    def rewrite_fact(self, record, **fields):
        body = {k: v for k, v in record.items() if k not in {"id", "ancestry"}}
        body.update(fields)
        rewritten = {**body, "id": digest(canonical(body))}
        write_json(self.path(rewritten), rewritten)
        return rewritten

    def test_hundred_snapshots_are_proven_with_bounded_reads_after_reopen(self):
        records = self.chain(100)
        first, last = records[0], records[-1]
        snapshots = self.open_store()
        self.assertNotIn(first["id"], snapshots._history_ids())
        with patch.object(snapshots, "get", wraps=snapshots.get) as reads:
            self.assertEqual(snapshots.require_descendant(first["id"], last["id"]), last)
        self.assertLessEqual(reads.call_count, snapshots.history_index + 2)
        # 99 = 1 + 2 + 32 + 64. The final landing reuses the validated root.
        self.assertEqual([c.args[0] for c in reads.call_args_list],
                         [records[i]["id"] for i in (0, 99, 98, 96, 64)])
        self.assertEqual(snapshots._descendant_distance_from(first["id"])(last["id"]), 99)

    def test_read_budget_is_inclusive_and_rejects_bits_outside_it(self):
        self.snapshots = self.open_store(history_index=3)
        first, *_, seven, eight = self.chain(9)
        with patch.object(self.snapshots, "get", wraps=self.snapshots.get) as reads:
            self.assertEqual(self.snapshots.require_descendant(first["id"], seven["id"]), seven)
        self.assertLessEqual(reads.call_count, self.snapshots.history_index + 2)
        with self.assertRaisesRegex(Denied, "^Ancestry fact incomplete within history budget$"):
            self.snapshots.require_descendant(first["id"], eight["id"])

    def test_sibling_chain_at_greater_depth_is_not_a_descendant(self):
        root, ancestor, _ = self.chain(3)
        sibling = self.chain(5, parent=root["id"], branch="sibling", publish=False)[-1]
        with self.assertRaisesRegex(SnapshotNotDescendant, "Replacement is not a newer descendant"):
            self.snapshots.require_descendant(ancestor["id"], sibling["id"])

    def test_missing_record_on_lift_path_fails_closed(self):
        records = self.chain(12)
        first, last = records[0], records[-1]
        self.assertEqual(self.snapshots.require_descendant(first["id"], last["id"]), last)
        self.path(records[10]).unlink()  # The first landing from depth 11 is depth 10.
        with self.assertRaisesRegex(Denied, "Snapshot not found"):
            self.snapshots.require_descendant(first["id"], last["id"])

    def test_creation_stops_at_an_unavailable_midpoint(self):
        first, _, midpoint, parent = self.chain(4)
        self.path(midpoint).unlink()
        child, = self.chain(1, parent=parent["id"])
        self.assertEqual(child["ancestry"], {"depth": 4, "up": [parent["id"], midpoint["id"]]})
        self.assertEqual(self.snapshots.require_descendant(parent["id"], child["id"]), child)
        with self.assertRaisesRegex(Denied, "Snapshot not found"):
            self.snapshots.require_descendant(first["id"], child["id"])

    def test_short_tables_walk_parents_within_the_new_budget(self):
        self.snapshots = self.open_store(history_index=1)
        first, _, _, third, fourth = self.chain(5)
        snapshots = self.open_store(history_index=3)
        self.assertEqual(snapshots.require_descendant_proof(first["id"], third["id"]), (third, 3))
        with self.assertRaisesRegex(Denied, "incomplete within history budget"):
            snapshots.require_descendant(first["id"], fourth["id"])
        self.path(first).unlink()
        self.assertEqual(snapshots.verify_descendant_distance(first["id"], third["id"], 3), third)
        with self.assertRaisesRegex(Denied, "incomplete within history budget"):
            snapshots.verify_descendant_distance(first["id"], fourth["id"], 4)

    def test_malformed_facts_are_rejected_without_fallback_or_inheritance(self):
        first, child = self.chain(2)
        parent_id = first["id"]
        for fact in (None, [], {"depth": 1}, {"depth": 1, "up": [], "extra": 0},
                     {"depth": True, "up": [parent_id]}, {"depth": -1, "up": [parent_id]},
                     {"depth": 1, "up": parent_id}, {"depth": 1, "up": [parent_id] * 9},
                     {"depth": 1, "up": [parent_id.upper()]}, {"depth": 1, "up": [1]},
                     {"depth": 0, "up": [parent_id]}, {"depth": 2, "up": [parent_id, None]},
                     {"depth": 1, "up": []}, {"depth": 1, "up": [child["id"]]},
                     {"depth": 1, "up": [parent_id], "base": None},
                     {"depth": 1, "up": [parent_id], "base": parent_id},
                     {"depth": 1, "up": [parent_id], "base": parent_id.upper()}):
            with self.subTest(fact=fact):
                malformed = self.rewrite_fact(child, ancestry=fact)
                with self.assertRaisesRegex(Denied, "ancestry"):
                    self.snapshots.get(malformed["id"])
                with self.assertRaises(Denied):
                    self.snapshots.require_descendant(parent_id, malformed["id"])
                with self.assertRaisesRegex(Denied, "ancestry"):
                    self.chain(1, parent=malformed["id"], publish=False)
        stripped = self.rewrite_fact(child)
        with self.assertRaisesRegex(Denied, "ancestry"):
            self.snapshots.get(stripped["id"])

    def test_facts_bind_depth_and_power_of_two_ancestors_but_not_code(self):
        records = self.chain(18)
        for i, record in enumerate(records):
            with self.subTest(depth=i):
                self.assertEqual(record["ancestry"], {"depth": i, "up": [
                    records[i - (1 << bit)]["id"] for bit in range(i.bit_length())]})
                self.assertEqual(record["code_digest"], self.captured["code_digest"])
                self.assertEqual(record["id"], digest(canonical({k: v for k, v in record.items() if k != "id"})))
