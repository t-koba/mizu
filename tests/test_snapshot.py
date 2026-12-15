"""Snapshot author fact: recorded only for a named, trusted role run."""
import tempfile
import unittest
from pathlib import Path

from mizu.errors import Denied
from mizu.fs import read_json
from mizu.snapshot import Snapshots


class SnapshotAuthorTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        workspace = self.root / "workspace"
        workspace.mkdir()
        self.store = Snapshots(self.root / "store", excludes=(), max_file=64,
                               max_bytes=4096, max_files=4)
        self.captured = self.store.capture_files(workspace)

    def create(self, **kwargs):
        return self.store.create(self.captured, goal="Goal", state="State", run=None,
                                 outcome="continue", summary="Summary", **kwargs)

    def records(self):
        return list((self.store.root / "snapshots").glob("*.json"))

    def test_author_is_exact_and_binds_the_immutable_record(self):
        authored = self.create(author="worker")
        self.assertEqual(authored["author"], "worker")
        self.assertEqual(self.store.get(authored["id"])["author"], "worker")
        self.assertEqual(read_json(self.records()[0])["author"], "worker")
        self.assertNotEqual(authored["id"], self.create()["id"])

    def test_system_snapshots_pin_effects_without_an_author(self):
        system = self.create()
        self.assertNotIn("author", system)
        self.assertNotIn("author", self.store.get(system["id"]))
        self.assertNotIn("author", read_json(self.records()[0]))
        self.assertNotIn("author", self.create(author=None))
        self.assertEqual(set(system), {"files", "code_digest", "skipped", "bytes", "reserved",
                                       "created_at", "goal", "goal_digest", "state", "run",
                                       "outcome", "finish_effects", "summary", "verification", "wake_at",
                                       "wake_generation", "parent", "ancestry", "id"})

    def test_non_identifier_authors_are_refused_without_writing_a_record(self):
        for author in ("", "Worker", "bad name", "-lead", "a" * 64,
                       7, True, [], {}, "with.dot"):
            with self.subTest(author=author), self.assertRaisesRegex(Denied, "author"):
                self.create(author=author)
        self.assertEqual(self.records(), [])


if __name__ == "__main__":
    unittest.main()
